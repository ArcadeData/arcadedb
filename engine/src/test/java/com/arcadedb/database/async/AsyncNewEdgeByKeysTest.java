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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #14448: {@code async().newEdgeByKeys(..., createVertexIfNotExist = true)} looked the keys up on the
 * caller's thread, so a key named by two calls before the first one was committed got two vertices (non-unique index) or failed the
 * whole worker batch with a duplicated key (unique index).
 */
class AsyncNewEdgeByKeysTest extends TestHelper {
  private final List<Throwable> errors          = new CopyOnWriteArrayList<>();
  private final AtomicInteger   edgeCallbacks   = new AtomicInteger();
  private final AtomicInteger   createdVertices = new AtomicInteger();

  private final NewEdgeCallback counting = (edge, createdSource, createdDestination) -> {
    edgeCallbacks.incrementAndGet();
    if (createdSource)
      createdVertices.incrementAndGet();
    if (createdDestination)
      createdVertices.incrementAndGet();
  };

  @ParameterizedTest
  @CsvSource({ "false,1", "false,4", "true,1", "true,4" })
  @Timeout(120)
  void aTriangleCreatesEachVertexOnce(final boolean unique, final int parallelLevel) {
    createSchema(unique);
    final DatabaseAsyncExecutor async = async(parallelLevel);

    final int[][] edges = { { 1, 2 }, { 2, 3 }, { 3, 1 } };
    for (final int[] e : edges)
      async.newEdgeByKeys("V", "id", e[0], "V", "id", e[1], true, "E", true, false, counting);
    async.waitCompletion();

    assertLoaded(3, 3);
  }

  @ParameterizedTest
  @CsvSource({ "false,1", "false,4", "true,1", "true,4" })
  @Timeout(300)
  void manyEdgesOverRepeatedKeysCreateEachVertexOnce(final boolean unique, final int parallelLevel) {
    createSchema(unique);
    final DatabaseAsyncExecutor async = async(parallelLevel);
    // SEVERAL BATCH BOUNDARIES, SO BOTH COMMITTED AND PENDING VERTICES ARE LOOKED UP
    async.setCommitEvery(17);

    final Random random = new Random(14448L);
    for (int i = 0; i < 300; i++) {
      // THE FIRST 40 EDGES NAME EVERY KEY AT LEAST ONCE
      final int source = i < 40 ? i : random.nextInt(40);
      async.newEdgeByKeys("V", "id", source, "V", "id", random.nextInt(40), true, "E", true, false, counting);
    }
    async.waitCompletion();

    assertLoaded(40, 300);
  }

  @ParameterizedTest
  @CsvSource({ "false,1", "false,4", "true,1", "true,4" })
  @Timeout(120)
  void theSameKeyForBothEndpointsCreatesOneVertex(final boolean unique, final int parallelLevel) {
    createSchema(unique);
    final DatabaseAsyncExecutor async = async(parallelLevel);
    final List<Boolean> flags = new CopyOnWriteArrayList<>();

    async.newEdgeByKeys("V", "id", 7, "V", "id", 7, true, "E", true, false, (edge, createdSource, createdDestination) -> {
      flags.add(createdSource);
      flags.add(createdDestination);
      counting.call(edge, createdSource, createdDestination);
    });
    async.waitCompletion();

    assertThat(flags).containsExactly(true, false);
    assertLoaded(1, 1);
  }

  @Test
  @Timeout(120)
  void theCallbackReportsWhichVerticesWereCreated() {
    createSchema(true);
    database.transaction(() -> database.newVertex("V").set("id", 1).save());
    final DatabaseAsyncExecutor async = async(4);
    final List<String> flags = new CopyOnWriteArrayList<>();
    final NewEdgeCallback recording = (edge, createdSource, createdDestination) -> flags.add(
        createdSource + "," + createdDestination);

    async.newEdgeByKeys("V", "id", 1, "V", "id", 2, true, "E", true, false, recording);
    async.newEdgeByKeys("V", "id", 3, "V", "id", 1, true, "E", true, false, recording);
    async.newEdgeByKeys("V", "id", 4, "V", "id", 5, true, "E", true, false, recording);
    async.newEdgeByKeys("V", "id", 2, "V", "id", 3, true, "E", true, false, recording);
    async.waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(flags).containsExactly("false,true", "true,false", "true,true", "false,false");
    assertThat(database.countType("V", false)).isEqualTo(5L);
  }

  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  @Timeout(120)
  void compositeKeysCreateEachVertexOnce(final Schema.INDEX_TYPE indexType, final boolean unique) {
    database.transaction(() -> {
      final VertexType v = database.getSchema().createVertexType("V");
      v.createProperty("name", Type.STRING);
      v.createProperty("number", Type.INTEGER);
      database.getSchema().createTypeIndex(indexType, unique, "V", "name", "number");
      database.getSchema().createEdgeType("E");
    });
    final DatabaseAsyncExecutor async = async(4);
    final String[] keys = { "name", "number" };

    for (int i = 0; i < 30; i++)
      async.newEdgeByKeys("V", keys, new Object[] { "a", i % 3 }, "V", keys, new Object[] { "b", i % 2 }, true, "E", true, false,
          counting);
    async.waitCompletion();

    assertLoaded(5, 30);
  }

  @ParameterizedTest
  @CsvSource({ "true,false,1", "true,false,4", "false,true,4", "false,false,4" })
  @Timeout(120)
  void lightweightAndUnidirectionalEdgesAndPropertiesAreHandled(final boolean bidirectional, final boolean light,
      final int parallelLevel) {
    createSchema(true);
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Typed").withBidirectional(bidirectional).create());
    final DatabaseAsyncExecutor async = async(parallelLevel);
    final List<Edge> created = new CopyOnWriteArrayList<>();

    for (int i = 0; i < 6; i++)
      async.newEdgeByKeys("V", "id", i % 3, "V", "id", (i + 1) % 3, true, "Typed", bidirectional, light,
          (edge, createdSource, createdDestination) -> created.add(edge), light ? new Object[0] : new Object[] { "weight", i });
    async.waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(created).hasSize(6);
    assertThat(database.countType("V", false)).isEqualTo(3L);
    long out = 0;
    long in = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM V")) {
      while (rs.hasNext()) {
        final Vertex vertex = rs.next().getVertex().get();
        out += vertex.countEdges(Vertex.DIRECTION.OUT, "Typed");
        in += vertex.countEdges(Vertex.DIRECTION.IN, "Typed");
      }
    }
    assertThat(out).isEqualTo(6L);
    assertThat(in).isEqualTo(bidirectional ? 6L : 0L);
    if (!light) {
      int weights = 0;
      for (final Edge edge : created)
        weights += database.lookupByRID(edge.getIdentity(), true).asEdge().getInteger("weight");
      assertThat(weights).isEqualTo(15);
    }
    assertCheckDatabaseClean();
  }

  @ParameterizedTest
  @CsvSource({ "false", "true" })
  @Timeout(120)
  void changingTheParallelLevelDuringALoadKeepsOneVertexPerKey(final boolean unique) {
    createSchema(unique);
    final DatabaseAsyncExecutor async = async(2);

    final int[] levels = { 6, 1, 4, 2, 5 };
    for (int i = 0; i < 500; i++) {
      if (i % 100 == 0)
        async.setParallelLevel(levels[i / 100]);
      async.newEdgeByKeys("V", "id", i % 25, "V", "id", (i * 7 + 1) % 25, true, "E", true, false, counting);
    }
    async.waitCompletion();

    assertLoaded(25, 500);
  }

  @ParameterizedTest
  @CsvSource({ "1", "4" })
  @Timeout(120)
  void schedulingFromACallbackWithAFullQueueDoesNotStall(final int parallelLevel) {
    database.getConfiguration().setValue(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE, 4 * parallelLevel);
    createSchema(true);
    final DatabaseAsyncExecutorImpl async = (DatabaseAsyncExecutorImpl) async(parallelLevel);
    async.setCheckForStalledQueuesMaxDelay(100);

    // ONE TASK SCHEDULES FAR MORE THAN ITS WORKER'S OWN QUEUE CAN HOLD
    async.newEdgeByKeys("V", "id", 0, "V", "id", 1, true, "E", true, false, (edge, createdSource, createdDestination) -> {
      counting.call(edge, createdSource, createdDestination);
      for (int i = 0; i < 50; i++)
        async.newEdgeByKeys("V", "id", i % 10, "V", "id", (i + 1) % 10, true, "E", true, false, counting);
    });
    async.waitCompletion();

    assertLoaded(10, 51);
  }

  @Test
  @Timeout(120)
  void aFullQueueDoesNotLetACallbacksTasksOvertakeTheQueuedOnes() {
    database.getConfiguration().setValue(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE, 4);
    createSchema(true);
    final DatabaseAsyncExecutorImpl async = (DatabaseAsyncExecutorImpl) async(1);
    // SHRINKING THE POOL KEEPS WORKER 0 AND ITS SMALLER QUEUE: REBUILD IT SO THE QUEUE HAS THE CONFIGURED 4 SLOTS
    async.recreateThreadsForTests();
    final List<Integer> order = new CopyOnWriteArrayList<>();

    // ONE SUCCESSOR PER SLOT OF THE QUEUE FITS IN IT, THE OTHERS FIND IT FULL. WHATEVER IS QUEUED, A waitCompletion() MARKER
    // INCLUDED, RUNS BEFORE WHAT IS SCHEDULED AFTER IT
    async.newEdgeByKeys("V", "id", -2, "V", "id", -1, true, "E", true, false, (edge, createdSource, createdDestination) -> {
      for (int i = 0; i < 12; i++) {
        final int position = i;
        async.newEdgeByKeys("V", "id", 2 * i, "V", "id", 2 * i + 1, true, "E", true, false,
            (e, source, destination) -> order.add(position));
      }
    });
    async.waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(order).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);
  }

  @Test
  @Timeout(120)
  void aSchemaMistakeIsRefusedOnTheCallingThread() {
    createSchema(true);
    database.transaction(() -> database.getSchema().createVertexType("NoIndex").createProperty("id", Type.INTEGER));
    final DatabaseAsyncExecutor async = async(2);

    assertThatThrownBy(
        () -> async.newEdgeByKeys("NoIndex", "id", 1, "V", "id", 2, true, "E", true, false, counting)).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("No index");
    assertThatThrownBy(
        () -> async.newEdgeByKeys("V", "id", 1, "Missing", "id", 2, true, "E", true, false, counting)).isInstanceOf(
        SchemaException.class);
    assertThatThrownBy(() -> async.newEdgeByKeys("V", "id", 1, "V", "id", 2, true, "V", true, false, counting)).isInstanceOf(
        SchemaException.class).hasMessageContaining("is not an edge type");
    async.waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  @Timeout(120)
  void theWorkerCreatesWithThePermissionsOfTheSubmitter() {
    // PERMISSIONS ARE ONLY CHECKED ON A DATABASE OPENED WITH A SECURITY MANAGER
    try (final DatabaseFactory secured = new DatabaseFactory("target/databases/AsyncNewEdgeByKeysSecuredTest").setSecurity(db -> {
    })) {
      if (secured.exists())
        secured.open().drop();

      final Database db = secured.create();
      try {
        db.transaction(() -> {
          db.getSchema().createVertexType("V").createProperty("id", Type.INTEGER);
          db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
          db.getSchema().createEdgeType("E");
        });
        db.async().onError(errors::add);
        final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(db.getDatabasePath());

        context.setCurrentUser(new ReadOnlyUser());
        try {
          db.async().newEdgeByKeys("V", "id", 1, "V", "id", 2, true, "E", true, false, counting);
        } finally {
          context.setCurrentUser(null);
        }
        db.async().waitCompletion();

        assertThat(errors).hasSize(1);
        assertThat(errors.getFirst()).isInstanceOf(SecurityException.class);
        assertThat(db.countType("V", false)).isZero();

        // THE WORKER DOES NOT KEEP THE PREVIOUS SUBMITTER'S IDENTITY
        errors.clear();
        db.async().newEdgeByKeys("V", "id", 1, "V", "id", 2, true, "E", true, false, counting);
        db.async().waitCompletion();

        assertThat(errors).isEmpty();
        assertThat(db.countType("V", false)).isEqualTo(2L);
      } finally {
        db.drop();
      }
    }
  }

  @ParameterizedTest
  @CsvSource({ "false", "true" })
  @Timeout(120)
  void aSubmitterWhoCannotReadDoesNotReuseAVertexByKey(final boolean committed) {
    try (final DatabaseFactory secured = new DatabaseFactory("target/databases/AsyncNewEdgeByKeysNoReadTest").setSecurity(db -> {
    })) {
      if (secured.exists())
        secured.open().drop();

      final Database db = secured.create();
      try {
        db.transaction(() -> {
          db.getSchema().createVertexType("V").createProperty("id", Type.INTEGER);
          db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
          db.getSchema().createEdgeType("E");
        });
        db.async().onError(errors::add);
        final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(db.getDatabasePath());

        // CREATING NEW VERTICES NEEDS NO READ GRANT
        context.setCurrentUser(new WriteOnlyUser());
        try {
          db.async().newEdgeByKeys("V", "id", 1, "V", "id", 2, true, "E", true, false, counting);
        } finally {
          context.setCurrentUser(null);
        }
        if (committed)
          db.async().waitCompletion();

        // REUSING ONE OF THEM DOES, WHETHER ITS BATCH HAS COMMITTED OR NOT
        context.setCurrentUser(new WriteOnlyUser());
        try {
          db.async().newEdgeByKeys("V", "id", 1, "V", "id", 3, true, "E", true, false, counting);
        } finally {
          context.setCurrentUser(null);
        }
        db.async().waitCompletion();

        assertThat(errors).hasSize(1);
        assertThat(errors.getFirst()).isInstanceOf(SecurityException.class).hasMessageContaining("read");
        assertThat(edgeCallbacks.get()).isEqualTo(1);

        // THE SAME NEW KEY ON BOTH ENDS FINDS ONLY THE VERTEX THE CALL ITSELF CREATED
        errors.clear();
        context.setCurrentUser(new WriteOnlyUser());
        try {
          db.async().newEdgeByKeys("V", "id", 7, "V", "id", 7, true, "E", true, false, counting);
        } finally {
          context.setCurrentUser(null);
        }
        db.async().waitCompletion();

        assertThat(errors).isEmpty();
        assertThat(edgeCallbacks.get()).isEqualTo(2);
      } finally {
        db.drop();
      }
    }
  }

  private static final class WriteOnlyUser implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return false;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return access != ACCESS.READ_RECORD;
    }

    @Override
    public String getName() {
      return "writeOnly";
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }

  private static final class ReadOnlyUser implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return false;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return access == ACCESS.READ_RECORD;
    }

    @Override
    public String getName() {
      return "readOnly";
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }

  @ParameterizedTest
  @CsvSource({ "1", "4" })
  @Timeout(120)
  void verticesAndEdgesSpreadOverTheBucketsOfTheirTypes(final int parallelLevel) {
    createBucketedSchema();
    final DatabaseAsyncExecutor async = async(parallelLevel);
    final AtomicInteger callbacksSeeingThreadSelectionOff = new AtomicInteger();

    for (int i = 0; i < 80; i++)
      async.newEdgeByKeys("V", "id", i, "V", "id", (i + 1) % 80, true, "E", true, false,
          (edge, createdSource, createdDestination) -> {
            counting.call(edge, createdSource, createdDestination);
            // THE CALLBACK IS USER CODE: IT SEES THE WORKER AS EVERY OTHER TASK LEAVES IT
            if (!DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).perThreadBucketSelection)
              callbacksSeeingThreadSelectionOff.incrementAndGet();
          });
    async.waitCompletion();

    assertLoaded(80, 80);
    assertThat(callbacksSeeingThreadSelectionOff.get()).isZero();
    for (final String type : new String[] { "V", "E" })
      for (final Bucket bucket : database.getSchema().getType(type).getBuckets(false))
        assertThat(database.countBucket(bucket.getName())).as("records of " + bucket.getName()).isEqualTo(10L);
  }

  @ParameterizedTest
  @CsvSource({ "1", "4" })
  @Timeout(120)
  void aPartitionedTypeKeepsItsPartitionBucket(final int parallelLevel) {
    createBucketedSchema();
    database.command("sql", "ALTER TYPE V BucketSelectionStrategy `partitioned('id')`");
    final DatabaseAsyncExecutor async = async(parallelLevel);

    for (int i = 0; i < 80; i++)
      async.newEdgeByKeys("V", "id", i, "V", "id", (i + 1) % 80, true, "E", true, false, counting);
    async.waitCompletion();

    assertLoaded(80, 80);
    final DocumentType type = database.getSchema().getType("V");
    final Set<Integer> used = new HashSet<>();
    database.transaction(() -> database.iterateType("V", false).forEachRemaining(record -> {
      final Document vertex = record.asVertex();
      assertThat(vertex.getIdentity().getBucketId()).isEqualTo(type.getBucketIdByRecord(vertex, false).getFileId());
      used.add(vertex.getIdentity().getBucketId());
    }));
    assertThat(used).hasSizeGreaterThan(1);
  }

  private void createBucketedSchema() {
    database.transaction(() -> {
      final VertexType v = database.getSchema().buildVertexType().withName("V").withTotalBuckets(8).create();
      v.createProperty("id", Type.INTEGER);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
      database.getSchema().buildEdgeType().withName("E").withTotalBuckets(8).create();
    });
  }

  private void createSchema(final boolean unique) {
    database.transaction(() -> {
      final VertexType v = database.getSchema().createVertexType("V");
      v.createProperty("id", Type.INTEGER);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, unique, "V", "id");
      database.getSchema().createEdgeType("E");
    });
  }

  private DatabaseAsyncExecutor async(final int parallelLevel) {
    final DatabaseAsyncExecutor async = database.async();
    async.setParallelLevel(parallelLevel);
    async.onError(errors::add);
    return async;
  }

  private void assertLoaded(final long vertices, final long edges) {
    assertThat(errors).isEmpty();
    assertThat(edgeCallbacks.get()).isEqualTo(edges);
    assertThat(createdVertices.get()).isEqualTo(vertices);
    // count(@rid) SCANS THE RECORDS, count(*) WOULD ONLY READ A CACHED COUNTER
    assertThat(scanCount("V")).isEqualTo(vertices);
    assertThat(scanCount("E")).isEqualTo(edges);
    long out = 0;
    long in = 0;
    final List<Object> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM V")) {
      while (rs.hasNext()) {
        final Vertex vertex = rs.next().getVertex().get();
        keys.add(vertex.get("id") + "/" + vertex.get("name") + "/" + vertex.get("number"));
        out += vertex.countEdges(Vertex.DIRECTION.OUT, "E");
        in += vertex.countEdges(Vertex.DIRECTION.IN, "E");
      }
    }
    assertThat(keys).doesNotHaveDuplicates();
    assertThat(out).isEqualTo(edges);
    assertThat(in).isEqualTo(edges);
    assertCheckDatabaseClean();
  }

  private long scanCount(final String type) {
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
