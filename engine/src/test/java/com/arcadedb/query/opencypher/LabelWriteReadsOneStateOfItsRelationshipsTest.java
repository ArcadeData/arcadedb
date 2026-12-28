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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.StripedEdgeList;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15729: a label write reads the relationships of the vertex, deletes them with it and re-creates them on the copy. A commit
 * of another transaction in the middle of that reading must refuse the label write: re-created from two states of the graph, a
 * relationship became a self loop, or went back to the properties it had before.
 * <p>
 * The interleavings are deterministic: the listener runs the other transactions, to their commit, right after the label write read
 * its n-th relationship record.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class LabelWriteReadsOneStateOfItsRelationshipsTest extends TestHelper {
  private static final long WAIT_S = 30;

  @BeforeEach
  void createGraph() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE PROPERTY V.id INTEGER");
      database.command("sql", "CREATE EDGE TYPE R");
    });
    // An edge list is walked newest first: 0->2 is read before 0->1
    database.transaction(() -> database.command("opencypher", """
        CREATE (a:V {id: 0}), (b:V {id: 1}), (c:V {id: 2}), (:V {id: 3})
        CREATE (a)-[:R {w: 1}]->(b) CREATE (b)-[:R {w: 1}]->(a) CREATE (a)-[:R {w: 1}]->(c)""").close());
    assertThat(relationships()).containsExactly("0->1:1", "0->2:1", "1->0:1");
  }

  /**
   * The neighbour moves twice after the list naming the relationship 0->1 was read and before its record is: the RID of that record
   * now holds the relationship 1->0, whose target is the vertex being moved, and it was re-created as a self loop.
   */
  @Test
  void aRelationshipWhoseRidWasTakenByAnotherOneIsNotReCreatedAsASelfLoop() throws Exception {
    final Throwable failure = labelWriteInterruptedAtRead(1, "MATCH (n:V {id: 1}) SET n:X", "MATCH (n:V {id: 1}) SET n:Y");

    assertThat(relationships()).containsExactly("0->1:1", "0->2:1", "1->0:1");
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    assertRetrySucceeds("0->1:1", "0->2:1", "1->0:1");
  }

  @Test
  void aPropertyOfARelationshipCommittedAfterItWasReadIsNotLost() throws Exception {
    final Throwable failure = labelWriteInterruptedAtRead(2, "MATCH (:V {id: 0})-[r:R]->(:V {id: 2}) SET r.w = 2");

    assertThat(relationships()).containsExactly("0->1:1", "0->2:2", "1->0:1");
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    assertRetrySucceeds("0->1:1", "0->2:2", "1->0:1");
  }

  @Test
  void aRelationshipCommittedAfterTheListWasReadIsNotLost() throws Exception {
    // The third record read is the only one of the incoming list
    final Throwable failure = labelWriteInterruptedAtRead(3, "MATCH (d:V {id: 3}), (a:V {id: 0}) CREATE (d)-[:R {w: 3}]->(a)");

    assertThat(relationships()).containsExactly("0->1:1", "0->2:1", "1->0:1", "3->0:3");
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    assertRetrySucceeds("0->1:1", "0->2:1", "1->0:1", "3->0:3");
  }

  /** A relationship of the vertex with itself is still moved once, and the label write goes through. */
  @Test
  void aGenuineSelfLoopIsKept() {
    database.transaction(() -> database.command("opencypher", "MATCH (a:V {id: 0}) CREATE (a)-[:R {w: 4}]->(a)").close());
    assertRetrySucceeds("0->0:4", "0->1:1", "0->2:1", "1->0:1");
  }

  /** The list of a super-node is striped: every relationship of it, in both directions, is still moved once. */
  @Test
  void theRelationshipsOfASuperNodeAreAllMoved() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    // One transaction per batch: a list is promoted on an append that finds it over the threshold
    for (int batch = 0; batch < 10; batch++)
      database.transaction(() -> database.command("opencypher", """
          MATCH (a:V {id: 0}) UNWIND range(1, 50) AS i CREATE (m:M) CREATE (a)-[:R {w: 5}]->(m) CREATE (m)-[:R {w: 6}]->(a)""").close());
    final DatabaseInternal db = (DatabaseInternal) database;
    database.transaction(() -> {
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:V {id: 0}) RETURN a")) {
        final VertexInternal hub = (VertexInternal) rs.next().<Vertex>getProperty("a").asVertex(true);
        assertThat(db.getGraphEngine().getEdgeHeadChunk(hub, Vertex.DIRECTION.OUT)).isInstanceOf(StripedEdgeList.class);
      }
    });

    database.transaction(() -> database.command("opencypher", "MATCH (n:V {id: 0}) SET n:X").close());

    try (final ResultSet rs = database.query("opencypher", """
        MATCH (a:X {id: 0})-[r:R]->(m:M) WITH a, count(r) AS o, count(DISTINCT m) AS om
        MATCH (a)<-[r:R]-(m:M) RETURN o, om, count(r) AS i, count(DISTINCT m) AS im""")) {
      final Result row = rs.next();
      for (final String name : List.of("o", "om", "i", "im"))
        assertThat(row.<Long>getProperty(name)).as(name).isEqualTo(500L);
    }
    assertThat(relationships()).containsExactly("0->1:1", "0->2:1", "1->0:1");
  }

  /**
   * Moves the vertex 0 with a label write, attempted once, and runs {@code statements} on another thread, each in its own
   * transaction, once the label write read its {@code nth} relationship record.
   *
   * @return what the label write failed with, or null when it committed
   */
  private Throwable labelWriteInterruptedAtRead(final int nth, final String... statements) throws Exception {
    final Thread writer = Thread.currentThread();
    final AtomicInteger reads = new AtomicInteger();
    final AtomicReference<Throwable> otherFailure = new AtomicReference<>();
    final AfterRecordReadListener listener = record -> {
      if (Thread.currentThread() == writer && reads.incrementAndGet() == nth) {
        final Thread other = new Thread(() -> {
          try {
            for (final String statement : statements)
              database.transaction(() -> database.command("opencypher", statement).close(), false, 1);
          } catch (final Throwable e) {
            otherFailure.set(e);
          }
        }, "other-writer");
        other.start();
        try {
          other.join(TimeUnit.SECONDS.toMillis(WAIT_S));
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        if (other.isAlive())
          otherFailure.set(new IllegalStateException("the other transactions did not finish within " + WAIT_S + "s"));
      }
      return record;
    };

    Throwable failure = null;
    database.getSchema().getType("R").getEvents().registerListener(listener);
    try {
      database.transaction(() -> database.command("opencypher", "MATCH (n:V {id: 0}) SET n:X").close(), false, 1);
    } catch (final Throwable e) {
      failure = e;
    } finally {
      database.getSchema().getType("R").getEvents().unregisterListener(listener);
    }
    assertThat(reads.get()).as("the label write reached the relationship it is interrupted at").isGreaterThanOrEqualTo(nth);
    assertThat(otherFailure.get()).as("the other transactions committed").isNull();
    return failure;
  }

  private void assertRetrySucceeds(final String... expected) {
    database.transaction(() -> database.command("opencypher", "MATCH (n:V {id: 0}) SET n:X").close());
    assertThat(relationships()).containsExactly(expected);
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:X {id: 0}) RETURN count(n) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
    }
  }

  private List<String> relationships() {
    final List<String> found = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a:V)-[r:R]->(b:V) RETURN a.id AS a, b.id AS b, r.w AS w ORDER BY a, b", Map.of())) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        found.add(row.getProperty("a") + "->" + row.getProperty("b") + ":" + row.getProperty("w"));
      }
    }
    return found;
  }
}
