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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.StatementSavepoint;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An edge is a record and an entry in two vertices, and to move a vertex deletes it and creates it anew. When such a call fails after its
 * first write, a caller that handles the exception and commits must not store the half that was written: an edge that a vertex does not
 * list, or the delete of the vertex that was to be moved.
 */
class HalfAppliedGraphWriteTest extends TestHelper {
  private RID a;
  private RID b;
  private RID c;

  @BeforeEach
  void threeVertices() {
    database.getSchema().buildVertexType().withName("V").withTotalBuckets(1).create();
    database.getSchema().buildVertexType().withName("Named").withTotalBuckets(1).create().createProperty("name", Type.STRING).setMandatory(true);
    database.getSchema().buildVertexType().withName("Other").withTotalBuckets(1).create();
    database.getSchema().buildEdgeType().withName("E").withTotalBuckets(1).create().createProperty("n", Type.INTEGER).setMax("10");
    database.getSchema().buildEdgeType().withName("Light").withTotalBuckets(1).withLightweight(true).create();
    database.transaction(() -> {
      a = database.newVertex("V").save().getIdentity();
      b = database.newVertex("V").save().getIdentity();
      c = database.newVertex("V").save().getIdentity();
      vertex(b).newEdge("E", vertex(c), "n", 1);
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "E", "Light" })
  void anEdgeToAVertexThatWasDeleted(final String type) {
    database.begin();
    final Vertex gone = vertex(c);
    delete(c);
    assertThatThrownBy(() -> vertex(a).newEdge(type, gone)).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    counts(2, 0);
  }

  @Test
  void anEdgeFromAVertexThatWasDeleted() {
    database.begin();
    final Vertex gone = vertex(c);
    delete(c);
    assertThatThrownBy(() -> gone.newEdge("E", vertex(a))).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    counts(2, 0);
  }

  @SuppressWarnings("deprecation")
  @Test
  void anEdgeOfTheOldLightweightCall() {
    database.begin();
    final Vertex gone = vertex(c);
    delete(c);
    assertThatThrownBy(() -> vertex(a).newLightEdge("Light", gone)).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    counts(2, 0);
  }

  @Test
  void severalEdgesOfWhichTheSecondIsRefused() {
    database.begin();
    assertThatThrownBy(() -> newEdges(5, 99)).isInstanceOf(ValidationException.class);
    commitIsRefused();
    counts(3, 1);
  }

  @Test
  void aListenerFailsAfterTheRecordOfTheEdgeWasStored() {
    final AfterRecordCreateListener failing = record -> {
      if (record instanceof Edge)
        throw new IllegalStateException("no edges");
    };
    database.getEvents().registerListener(failing);
    try {
      database.begin();
      assertThatThrownBy(() -> vertex(a).newEdge("E", vertex(b))).isInstanceOf(IllegalStateException.class);
      commitIsRefused();
    } finally {
      database.getEvents().unregisterListener(failing);
    }
    counts(3, 1);
  }

  @Test
  void aVertexThatItsNewTypeRefuses() {
    database.begin();
    assertThatThrownBy(() -> vertex(b).moveToType("Named")).isInstanceOf(ValidationException.class);
    commitIsRefused();
    counts(3, 1);
  }

  @Test
  void aVertexThatAListenerRefusesInItsNewType() {
    final BeforeRecordCreateListener refusing = record -> !(record instanceof Vertex);
    database.getEvents().registerListener(refusing);
    try {
      database.begin();
      assertThatThrownBy(() -> vertex(b).moveToType("Other")).isInstanceOf(RecordVetoedException.class);
      commitIsRefused();
    } finally {
      database.getEvents().unregisterListener(refusing);
    }
    counts(3, 1);
  }

  /** The vertex is deleted by then, although the delete did not return. */
  @Test
  void aListenerFailsAfterTheVertexToMoveWasDeleted() {
    final AfterRecordDeleteListener failing = record -> {
      if (record instanceof Vertex)
        throw new IllegalStateException("no deletes");
    };
    database.getEvents().registerListener(failing);
    try {
      database.begin();
      assertThatThrownBy(() -> vertex(b).moveToType("Other")).isInstanceOf(IllegalStateException.class);
      commitIsRefused();
    } finally {
      database.getEvents().unregisterListener(failing);
    }
    counts(3, 1);
  }

  /** The entry of the first vertex is written by then. */
  @SuppressWarnings("deprecation")
  @ParameterizedTest
  @ValueSource(strings = { "newEdge", "newLightEdge", "newEdges" })
  void aListenerFailsAfterTheFirstEntryOfALightweightEdge(final String call) {
    final GraphEngine.EdgeWriteListener failing = new GraphEngine.EdgeWriteListener() {
      @Override
      public void onLightEdgeCreated(final Edge edge) {
        throw new IllegalStateException("no light edges");
      }

      @Override
      public void onEdgesWrittenInBulk(final Set<String> edgeTypeNames) {
        // not called by these
      }
    };
    final GraphEngine engine = ((DatabaseInternal) database).getGraphEngine();
    engine.registerEdgeWriteListener(failing);
    try {
      database.begin();
      assertThatThrownBy(() -> {
        switch (call) {
        case "newEdge" -> vertex(a).newEdge("Light", vertex(b));
        case "newLightEdge" -> vertex(a).newLightEdge("Light", vertex(b));
        default -> engine.newEdges((VertexInternal) vertex(a),
            List.of(new GraphEngine.CreateEdgeOperation("Light", vertex(b), new Object[0])), true);
        }
      }).isInstanceOf(IllegalStateException.class);
      commitIsRefused();
    } finally {
      engine.unregisterEdgeWriteListener(failing);
    }
    counts(3, 1);
  }

  /** A function a statement calls can handle the failure and commit before the statement ends. */
  @Test
  void theCommitInsideTheRunningStatementIsRefused() {
    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    final StatementSavepoint statement = tx.beginStatement();
    assertThatThrownBy(() -> newEdges(5, 99)).isInstanceOf(ValidationException.class);
    assertThatThrownBy(() -> tx.commit1stPhase(true)).isInstanceOf(TransactionException.class)
        .hasMessageContaining("after a part of it was written");
    // the statement can still be taken back, and the transaction goes on
    assertThat(tx.rollbackStatement(statement)).isTrue();
    tx.endStatement(statement);
    vertex(a).newEdge("E", vertex(b), "n", 2);
    database.commit();
    counts(3, 2);
  }

  /** Without a transaction of the caller, the call is one transaction: the record of the edge was committed on its own. */
  @SuppressWarnings("deprecation")
  @ParameterizedTest
  @ValueSource(strings = { "newEdge", "newEdge light", "newLightEdge", "newEdges" })
  void aCallThatStartsItsOwnTransaction(final String call) {
    delete(c);
    database.setAutoTransaction(true);
    try {
      assertThatThrownBy(() -> newEdgeWithoutTransaction(call, c)).isInstanceOf(RuntimeException.class);
      assertThat(database.isTransactionActive()).isFalse();
      counts(2, 0);
      newEdgeWithoutTransaction(call, b);
      assertThat(database.isTransactionActive()).isFalse();
    } finally {
      database.setAutoTransaction(false);
    }
    database.transaction(() -> {
      assertThat(vertex(a).countEdges(Vertex.DIRECTION.OUT)).isEqualTo(1);
      assertThat(vertex(b).countEdges(Vertex.DIRECTION.IN)).isEqualTo(1);
    });
  }

  @SuppressWarnings("deprecation")
  private void newEdgeWithoutTransaction(final String call, final RID to) {
    switch (call) {
    case "newEdge" -> vertex(a).newEdge("E", to);
    case "newEdge light" -> vertex(a).newEdge("Light", to);
    case "newLightEdge" -> vertex(a).newLightEdge("Light", to);
    default -> ((DatabaseInternal) database).getGraphEngine()
        .newEdges((VertexInternal) vertex(a), List.of(new GraphEngine.CreateEdgeOperation("E", to, new Object[0])), true);
    }
  }

  /** What failed before its first write, or took it back itself, leaves the transaction as it was. */
  @Test
  void theTransactionGoesOnWhenNothingWasWritten() {
    database.transaction(() -> {
      assertThatThrownBy(() -> vertex(a).newEdge("E", vertex(b), "n", 99)).isInstanceOf(ValidationException.class);
      assertThatThrownBy(() -> newEdges(99, 5)).isInstanceOf(ValidationException.class);
      assertThatThrownBy(() -> vertex(b).moveToType("Nowhere")).isInstanceOf(RuntimeException.class);
      vertex(a).newEdge("E", vertex(b), "n", 2);
    });
    counts(3, 2);
  }

  /** A lightweight edge has no record, so nothing is written when the list of its first vertex is refused. */
  @Test
  void theTransactionGoesOnAfterALightweightEdgeFromADeletedVertex() {
    database.begin();
    final Vertex gone = vertex(c);
    delete(c);
    assertThatThrownBy(() -> gone.newEdge("Light", vertex(b))).isInstanceOf(ConcurrentModificationException.class);
    assertThatThrownBy(() -> database.command("sql", "CREATE EDGE Light FROM ? TO ?", gone, b).close()).isInstanceOf(RuntimeException.class);
    vertex(a).newEdge("E", vertex(b), "n", 2);
    database.commit();
    counts(2, 1);
  }

  /** The savepoint of a statement takes the half back, so the transaction can go on. */
  @Test
  void theTransactionGoesOnAfterAStatement() {
    database.begin();
    final Vertex gone = vertex(c);
    delete(c);
    assertThatThrownBy(() -> database.command("sql", "CREATE EDGE E FROM ? TO ?", a, gone).close()).isInstanceOf(
        ConcurrentModificationException.class);
    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX " + b + " TO TYPE:Named").close()).isInstanceOf(ValidationException.class);
    vertex(a).newEdge("E", vertex(b), "n", 2);
    database.commit();
    counts(2, 1);
  }

  private void newEdges(final int first, final int second) {
    ((DatabaseInternal) database).getGraphEngine().newEdges((VertexInternal) vertex(a),
        List.of(new GraphEngine.CreateEdgeOperation("E", vertex(b), new Object[] { "n", first }),
            new GraphEngine.CreateEdgeOperation("E", vertex(c), new Object[] { "n", second })), true);
  }

  private void commitIsRefused() {
    assertThatThrownBy(() -> database.commit()).isInstanceOf(TransactionException.class).hasMessageContaining("after a part of it was written");
    if (database.isTransactionActive())
      database.rollback();
  }

  private Vertex vertex(final RID rid) {
    return database.lookupByRID(rid, true).asVertex();
  }

  /** By a transaction of another thread that commits. */
  private void delete(final RID rid) {
    final Thread other = new Thread(() -> database.transaction(() -> database.deleteRecord(vertex(rid))));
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
      // read, not counted: countType() answers from a cached counter
      assertThat(database.iterateType("V", true)).toIterable().hasSize(vertices);
      assertThat(database.iterateType("Named", true)).toIterable().isEmpty();
      assertThat(database.iterateType("Other", true)).toIterable().isEmpty();
      assertThat(database.iterateType("E", true)).toIterable().hasSize(edges);
      final long[] listed = new long[2];
      database.iterateType("V", true).forEachRemaining(one -> {
        listed[0] += one.asVertex().countEdges(Vertex.DIRECTION.OUT);
        listed[1] += one.asVertex().countEdges(Vertex.DIRECTION.IN);
      });
      assertThat(listed).containsExactly(edges, edges);
    });
    try (final ResultSet check = database.command("sql", "CHECK DATABASE")) {
      assertThat((Iterable<?>) check.next().getProperty("warnings")).isEmpty();
    }
  }
}
