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
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A vertex delete removed the vertex when a before-delete listener (or a BEFORE DELETE trigger) refused the delete of
 * one of its edges. The edge stayed and pointed to a vertex that was gone. The refusal of the edge now refuses the vertex delete, and
 * the edges deleted before the refused one do not survive in a transaction that commits.
 */
class VetoedEdgeDeleteKeepsVertexTest extends TestHelper {
  private RID v1;
  private RID v2;
  private RID v3;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("n", 1).save();
      final MutableVertex b = database.newVertex("V").set("n", 2).save();
      final MutableVertex c = database.newVertex("V").set("n", 3).save();
      a.newEdge("E", b);
      a.newEdge("E", c);
      v1 = a.getIdentity();
      v2 = b.getIdentity();
      v3 = c.getIdentity();
    });
  }

  // Regression: #14696
  @Test
  void aBeforeDeleteTriggerOnTheEdgeTypeRefusesTheDeleteOfTheVertex() {
    database.command("sql", "CREATE TRIGGER keep_e BEFORE DELETE ON TYPE E EXECUTE SQL 'SELECT false AS ok'");

    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("sql", "DELETE FROM V WHERE n = 1")));

    assertThat(thrown).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
    assertThat(thrown).hasStackTraceContaining("Cannot delete vertex " + v1);
    assertGraphIntact();
  }

  // Regression: #14696
  @Test
  void aListenerThatRefusesTheSecondEdgeLeavesNoEdgeDeletedInACallerTransaction() {
    final AtomicInteger edgesAsked = new AtomicInteger();
    final BeforeRecordDeleteListener refuseSecondEdge = record -> !(record instanceof Edge) || edgesAsked.incrementAndGet() != 2;
    database.getEvents().registerListener(refuseSecondEdge);
    try {
      database.begin();
      final Throwable thrown = catchThrowable(() -> v1.asVertex().delete());
      assertThat(thrown).isInstanceOf(RecordVetoedException.class);
      assertThat(edgesAsked.get()).isEqualTo(2);

      // the first edge is already deleted in this transaction: committing it would publish a vertex that lost an edge
      assertThat(catchThrowable(() -> database.commit())).isInstanceOf(TransactionException.class);
      if (database.isTransactionActive())
        database.rollback();
    } finally {
      database.getEvents().unregisterListener(refuseSecondEdge);
    }
    assertGraphIntact();
  }

  // Regression: #14696
  @Test
  void aRefusedSqlDeleteInACallerTransactionIsTakenBackAndTheTransactionCommits() {
    final AtomicInteger edgesAsked = new AtomicInteger();
    final BeforeRecordDeleteListener refuseSecondEdge = record -> !(record instanceof Edge) || edgesAsked.incrementAndGet() != 2;
    database.getEvents().registerListener(refuseSecondEdge);
    try {
      database.begin();
      final Throwable thrown = catchThrowable(() -> database.command("sql", "DELETE FROM V WHERE n = 1"));
      assertThat(thrown).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
      database.newVertex("V").set("n", 4).save();
      database.commit();
    } finally {
      database.getEvents().unregisterListener(refuseSecondEdge);
    }
    assertGraphIntact();
    assertThat(database.countType("V", false)).isEqualTo(4);
  }

  // Regression: #14696
  /**
   * The write counter the first version of the fix asked does not see the index entries a vertex delete removes before it walks the
   * edges: with the FIRST edge refused nothing was counted, and a caller that caught the refusal and committed published the vertex
   * without its index entries, so an indexed lookup no longer found it.
   */
  @Test
  void aRefusedFirstEdgeOfAnIndexedVertexInACallerTransactionRefusesTheCommit() {
    indexN();
    final BeforeRecordDeleteListener refuseEveryEdge = record -> !(record instanceof Edge);
    database.getEvents().registerListener(refuseEveryEdge);
    try {
      database.begin();
      assertThat(catchThrowable(() -> v1.asVertex().delete())).isInstanceOf(RecordVetoedException.class);

      assertThat(catchThrowable(() -> database.commit())).isInstanceOf(TransactionException.class);
      if (database.isTransactionActive())
        database.rollback();
    } finally {
      database.getEvents().unregisterListener(refuseEveryEdge);
    }
    assertGraphIntact();
    assertIndexedLookupFindsV1();
  }

  // Regression: #14696
  /** The openCypher DETACH DELETE reaches the same vertex delete: refused at the second edge, taken back, the transaction commits. */
  @Test
  void aCypherDetachDeleteRefusedAtAnEdgeInACallerTransactionIsTakenBack() {
    indexN();
    final AtomicInteger edgesAsked = new AtomicInteger();
    final BeforeRecordDeleteListener refuseSecondEdge = record -> !(record instanceof Edge) || edgesAsked.incrementAndGet() != 2;
    database.getEvents().registerListener(refuseSecondEdge);
    try {
      database.begin();
      final Throwable thrown = catchThrowable(() -> database.command("opencypher", "MATCH (v:V {n: 1}) DETACH DELETE v"));
      assertThat(thrown).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
      assertThat(edgesAsked.get()).isEqualTo(2);
      database.commit();
    } finally {
      database.getEvents().unregisterListener(refuseSecondEdge);
    }
    assertGraphIntact();
    assertIndexedLookupFindsV1();
  }

  // Regression: #14696
  /** A statement that is refused before it changed anything leaves the caller's transaction usable. */
  @Test
  void aSqlDeleteRefusedAtItsFirstEdgeInACallerTransactionLeavesTheTransactionUsable() {
    indexN();
    database.command("sql", "CREATE TRIGGER keep_e BEFORE DELETE ON TYPE E EXECUTE SQL 'SELECT false AS ok'");

    database.begin();
    final Throwable thrown = catchThrowable(() -> database.command("sql", "DELETE FROM V WHERE n = 1"));
    assertThat(thrown).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
    database.newVertex("V").set("n", 4).save();
    database.commit();

    assertGraphIntact();
    assertIndexedLookupFindsV1();
    assertThat(database.countType("V", false)).isEqualTo(4);
  }

  // Regression: #14696
  /**
   * A statement that goes on after the refusal (here the listener of the record it creates catches it) is not taken back to its
   * savepoint, so the half-applied vertex delete would be committed with the statement: the transaction is refused its commit.
   */
  @Test
  void aStatementThatCatchesTheRefusalAndGoesOnRefusesTheCommit() {
    indexN();
    database.getSchema().createDocumentType("Marker");
    final AtomicInteger edgesAsked = new AtomicInteger();
    final BeforeRecordDeleteListener refuseSecondEdge = record -> !(record instanceof Edge) || edgesAsked.incrementAndGet() != 2;
    final AtomicInteger refusalsCaught = new AtomicInteger();
    final AfterRecordCreateListener deleteV1 = record -> {
      if (record.asDocument().getTypeName().equals("Marker"))
        try {
          v1.asVertex().delete();
        } catch (final RecordVetoedException e) {
          refusalsCaught.incrementAndGet();
        }
    };
    database.getEvents().registerListener(refuseSecondEdge);
    database.getEvents().registerListener(deleteV1);
    try {
      database.begin();
      database.command("sql", "INSERT INTO Marker SET x = 1");
      assertThat(refusalsCaught.get()).isEqualTo(1);

      assertThat(catchThrowable(() -> database.commit())).isInstanceOf(TransactionException.class);
      if (database.isTransactionActive())
        database.rollback();
    } finally {
      database.getEvents().unregisterListener(deleteV1);
      database.getEvents().unregisterListener(refuseSecondEdge);
    }
    assertGraphIntact();
    assertIndexedLookupFindsV1();
  }

  private void indexN() {
    database.getSchema().getType("V").createProperty("n", Type.INTEGER);
    database.getSchema().getType("V").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "n");
  }

  private void assertIndexedLookupFindsV1() {
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE n = 1")) {
        assertThat(rs.stream().map(Result::getIdentity).map(o -> o.orElse(null)).toList()).containsExactly(v1);
      }
    });
  }

  private void assertGraphIntact() {
    database.transaction(() -> {
      assertThat(database.existsRecord(v1)).isTrue();
      assertThat(database.countType("E", false)).isEqualTo(2);
      assertThat(v1.asVertex().countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(2);
      assertThat(v2.asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(1);
      assertThat(v3.asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(1);
      try (final ResultSet rs = database.query("sql", "SELECT n, in().n AS i FROM V WHERE n IN [2, 3] ORDER BY n")) {
        assertThat(rs.stream().map(Result::toMap).map(m -> m.get("n")).toList()).containsExactly(2, 3);
      }
    });
    final Map<String, Object> check = database.command("sql", "CHECK DATABASE").next().toMap();
    assertThat((Collection<?>) check.get("corruptedRecords")).isEmpty();
  }
}
