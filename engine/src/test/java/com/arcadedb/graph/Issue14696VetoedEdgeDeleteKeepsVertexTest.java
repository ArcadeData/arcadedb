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
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14696: a vertex delete removed the vertex when a before-delete listener (or a BEFORE DELETE trigger) refused the delete of
 * one of its edges. The edge stayed and pointed to a vertex that was gone. The refusal of the edge now refuses the vertex delete, and
 * the edges deleted before the refused one do not survive in a transaction that commits.
 */
class Issue14696VetoedEdgeDeleteKeepsVertexTest extends TestHelper {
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

  @Test
  void aBeforeDeleteTriggerOnTheEdgeTypeRefusesTheDeleteOfTheVertex() {
    database.command("sql", "CREATE TRIGGER keep_e BEFORE DELETE ON TYPE E EXECUTE SQL 'SELECT false AS ok'");

    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("sql", "DELETE FROM V WHERE n = 1")));

    assertThat(thrown).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
    assertThat(thrown).hasStackTraceContaining("Cannot delete vertex " + v1);
    assertGraphIntact();
  }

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
