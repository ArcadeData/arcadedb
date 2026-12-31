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
package com.arcadedb.database.async;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for issue #15486: a callback running on an asynchronous worker that hands a record created in that worker's open
 * batch, and not committed yet, back to the executor ({@code newEdge}, {@code updateRecord}, {@code deleteRecord}) had the task
 * routed by the record's bucket, to a worker whose transaction cannot see the record: the follow-up failed or was lost.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class AsyncPendingRecordRoutingTest extends TestHelper {
  private static final int ROUNDS = 40;

  private final List<Throwable> errors    = new CopyOnWriteArrayList<>();
  private final AtomicInteger   followUps = new AtomicInteger();

  /**
   * The follow-up edge of each round goes from the source of the edge {@code newEdgeByKeys} created to its destination ("pending"),
   * from that source to a vertex committed before the load ("toHub"), or from that committed vertex to the source ("fromHub").
   */
  @ParameterizedTest
  @CsvSource({ //
      "1,8,true,pending,", "2,8,true,pending,", "4,8,true,pending,", "8,8,true,pending,", "4,4,true,pending,", "4,1,true,pending,",
      "2,8,false,pending,", "4,8,false,pending,", "8,8,false,pending,", "4,1,false,pending,", //
      "4,8,true,toHub,", "4,8,false,toHub,", "4,1,true,toHub,", "4,8,true,fromHub,", "4,8,false,fromHub,", "4,1,true,fromHub,", //
      "4,8,true,pending,thread", "4,8,false,toHub,thread", "4,8,true,fromHub,thread" })
  @Timeout(120)
  void aFollowUpEdgeFromANewEdgeCallbackFindsItsPendingEndpoint(final int parallelLevel, final int buckets,
      final boolean bidirectional, final String target, final String strategy) {
    createSchema(buckets, bidirectional, strategy);
    final RID[] hubHolder = new RID[1];
    database.transaction(() -> hubHolder[0] = database.newVertex("Hub").save().getIdentity());
    final RID hub = hubHolder[0];
    final DatabaseAsyncExecutor async = async(parallelLevel);

    for (int i = 0; i < ROUNDS; i++)
      async.newEdgeByKeys("V", "id", i, "V", "id", 1000 + i, true, "E", true, false, (edge, createdSource, createdDestination) -> {
        final Vertex source = edge.getOutVertex();
        switch (target) {
        case "pending" -> async.newEdge(source, "F", edge.getIn(), false, (e, s, d) -> followUps.incrementAndGet());
        case "toHub" -> async.newEdge(source, "F", hub, false, (e, s, d) -> followUps.incrementAndGet());
        default -> async.newEdge(hub.asVertex(), "F", source.getIdentity(), false, (e, s, d) -> followUps.incrementAndGet());
        }
      });
    async.waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(followUps.get()).isEqualTo(ROUNDS);
    assertThat(scanCount("V")).isEqualTo(2L * ROUNDS);
    assertThat(scanCount("E")).isEqualTo(ROUNDS);
    assertThat(scanCount("F")).isEqualTo(ROUNDS);

    long out = 0;
    long in = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM V")) {
      while (rs.hasNext()) {
        final Vertex vertex = rs.next().getVertex().get();
        out += vertex.countEdges(Vertex.DIRECTION.OUT, "F");
        in += vertex.countEdges(Vertex.DIRECTION.IN, "F");
      }
    }
    final Vertex hubVertex = hub.asVertex();
    out += hubVertex.countEdges(Vertex.DIRECTION.OUT, "F");
    in += hubVertex.countEdges(Vertex.DIRECTION.IN, "F");
    assertThat(out).isEqualTo(ROUNDS);
    assertThat(in).isEqualTo(bidirectional ? ROUNDS : 0L);
    assertCheckDatabaseClean();
  }

  @ParameterizedTest
  @CsvSource({ "1,8", "2,8", "4,8", "8,8", "4,1" })
  @Timeout(120)
  void anUpdateOfAPendingVertexFromANewEdgeCallbackIsApplied(final int parallelLevel, final int buckets) {
    createSchema(buckets, true, null);
    final DatabaseAsyncExecutor async = async(parallelLevel);

    for (int i = 0; i < ROUNDS; i++)
      async.newEdgeByKeys("V", "id", i, "V", "id", 1000 + i, true, "E", true, false,
          (edge, createdSource, createdDestination) -> async.updateRecord(edge.getOutVertex().modify().set("touched", true),
              record -> followUps.incrementAndGet()));
    async.waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(followUps.get()).isEqualTo(ROUNDS);
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS n FROM V WHERE touched = true")) {
      assertThat(rs.next().<Long>getProperty("n")).isEqualTo(ROUNDS);
    }
    assertCheckDatabaseClean();
  }

  @ParameterizedTest
  @CsvSource({ "1,8", "2,8", "4,8", "8,8", "4,1" })
  @Timeout(120)
  void aDeleteOfAPendingEdgeFromANewEdgeCallbackIsApplied(final int parallelLevel, final int buckets) {
    createSchema(buckets, true, null);
    final DatabaseAsyncExecutor async = async(parallelLevel);

    for (int i = 0; i < ROUNDS; i++)
      async.newEdgeByKeys("V", "id", i, "V", "id", 1000 + i, true, "E", true, false,
          (edge, createdSource, createdDestination) -> async.deleteRecord(edge, record -> followUps.incrementAndGet()));
    async.waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(followUps.get()).isEqualTo(ROUNDS);
    assertThat(scanCount("V")).isEqualTo(2L * ROUNDS);
    assertThat(scanCount("E")).isZero();
    assertCheckDatabaseClean();
  }

  /**
   * The follow-up edge between a pending vertex and a committed one is part of the batch that created the vertex: when that batch is
   * rolled back, no side of the edge survives, the committed vertex's adjacency included.
   */
  @ParameterizedTest
  @CsvSource({ "4,8,true", "4,8,false", "8,8,true", "4,1,true" })
  @Timeout(120)
  void aFollowUpEdgeOnAPendingVertexIsRolledBackWithItsBatch(final int parallelLevel, final int buckets,
      final boolean bidirectional) throws InterruptedException {
    createSchema(buckets, bidirectional, null);
    final CountDownLatch scheduled = new CountDownLatch(1);
    final RID[] hubHolder = new RID[1];
    database.transaction(() -> hubHolder[0] = database.newVertex("Hub").save().getIdentity());
    final RID hub = hubHolder[0];
    final DatabaseAsyncExecutor async = async(parallelLevel);
    async.setCommitEvery(1000);

    async.newEdgeByKeys("V", "id", 1, "V", "id", 2, true, "E", true, false, (edge, createdSource, createdDestination) -> {
      final Vertex source = edge.getOutVertex();
      async.newEdge(source, "F", hub, false, (e, s, d) -> followUps.incrementAndGet());
      async.newEdge(hub.asVertex(), "F", source.getIdentity(), false, (e, s, d) -> followUps.incrementAndGet());
      // A DESTINATION THAT DOES NOT EXIST FAILS THIS THIRD TASK, AFTER THE TWO EDGES, ON THE SAME WORKER: THE BATCH IS ROLLED BACK WHOLE
      async.newEdge(source, "F", new RID(hub.getBucketId(), 999_999L), false, (e, s, d) -> followUps.incrementAndGet());
      scheduled.countDown();
    });
    // A waitCompletion() MARKER COMMITS THE BATCH: IT MUST QUEUE BEHIND THE THREE TASKS, NOT BETWEEN THEM AND THE VERTICES
    assertThat(scheduled.await(60, TimeUnit.SECONDS)).as("the callback scheduled its follow-ups").isTrue();
    async.waitCompletion();

    assertThat(followUps.get()).as(errors.toString()).isEqualTo(2);
    assertThat(errors).hasSize(1);
    errors.clear();
    assertThat(scanCount("V")).as("vertices of the rolled back batch").isZero();
    assertThat(scanCount("E")).as("E edges of the rolled back batch").isZero();
    assertThat(scanCount("F")).as("F edges of the rolled back batch").isZero();
    final Vertex hubVertex = hub.asVertex();
    assertThat(hubVertex.countEdges(Vertex.DIRECTION.OUT, "F")).isZero();
    assertThat(hubVertex.countEdges(Vertex.DIRECTION.IN, "F")).isZero();
    assertCheckDatabaseClean();
  }

  private void createSchema(final int buckets, final boolean bidirectional, final String strategy) {
    database.transaction(() -> {
      final VertexType v = database.getSchema().buildVertexType().withName("V").withTotalBuckets(buckets).create();
      v.createProperty("id", Type.INTEGER);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
      database.getSchema().buildVertexType().withName("Hub").withTotalBuckets(1).create();
      database.getSchema().buildEdgeType().withName("E").withTotalBuckets(buckets).create();
      database.getSchema().buildEdgeType().withName("F").withTotalBuckets(buckets).withBidirectional(bidirectional).create();
    });
    if (strategy != null)
      for (final String type : new String[] { "V", "E", "F" })
        database.command("sql", "ALTER TYPE " + type + " BucketSelectionStrategy `" + strategy + "`");
  }

  private DatabaseAsyncExecutor async(final int parallelLevel) {
    final DatabaseAsyncExecutor async = database.async();
    async.setParallelLevel(parallelLevel);
    async.onError(errors::add);
    return async;
  }

  private long scanCount(final String type) {
    // count(@rid) SCANS THE RECORDS, count(*) WOULD ONLY READ A CACHED COUNTER
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS n FROM " + type)) {
      return rs.next().<Long>getProperty("n");
    }
  }

  private void assertCheckDatabaseClean() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Long>getProperty("totalWarnings")).isZero();
      assertThat(check.<Long>getProperty("totalErrors")).isZero();
    }
  }
}
