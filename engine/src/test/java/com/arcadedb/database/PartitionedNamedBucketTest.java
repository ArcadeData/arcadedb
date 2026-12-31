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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * On a type with partitioned bucket selection, a record written into a named bucket its partition key does not map to
 * was missed by every lookup by the key (pruned to the mapped bucket), and the UNIQUE index accepted the same key once per bucket.
 * A named bucket that is not the record's partition bucket is now refused. The key 50 maps to the third bucket (T_2, VT_2, ET_2, TD_2).
 */
class PartitionedNamedBucketTest extends TestHelper {

  @Override
  protected void beginTest() {
    for (final String[] spec : new String[][] { { "T", "DOCUMENT", "" }, { "VT", "VERTEX", "" }, { "ET", "EDGE", "" },
        { "TD", "DOCUMENT", " (default 50)" } }) {
      final String typeName = spec[0];
      database.command("sql", "CREATE " + spec[1] + " TYPE " + typeName + " BUCKETS 3");
      database.command("sql", "CREATE PROPERTY " + typeName + ".k INTEGER" + spec[2]);
      database.command("sql", "CREATE INDEX ON " + typeName + " (k) UNIQUE");
      database.command("sql", "ALTER TYPE " + typeName + " BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    }
    database.command("sql", "CREATE DOCUMENT TYPE RR BUCKETS 3");
  }

  // Regression: #14697
  @Test
  void insertIntoAnotherBucketThanThePartitionBucketIsRefused() {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("sql", "INSERT INTO BUCKET:T_0 SET k = 50")));

    assertRefusedFor(thrown, "T_2");
    assertThat(database.countType("T", false)).isEqualTo(0);
  }

  // Regression: #14697
  @Test
  void insertIntoThePartitionBucketIsAcceptedAndFoundByTheKey() {
    database.transaction(() -> database.command("sql", "INSERT INTO BUCKET:T_2 SET k = 50"));

    assertThat(countByKey("T", 50)).isEqualTo(1);
    final Throwable duplicate = catchThrowable(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET k = 50")));
    assertThat(causeOfType(duplicate, DuplicatedKeyException.class)).isNotNull();
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  // Regression: #14697
  @Test
  void theJavaApiSaveIntoAnotherBucketIsRefused() {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.newDocument("T").set("k", 50).save("T_1")));

    assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
    assertThat(thrown.getMessage()).contains("maps to bucket 'T_2'");
    assertThat(database.countType("T", false)).isEqualTo(0);
  }

  // Regression: #14697
  @Test
  void moveVertexToAnotherBucketThanThePartitionBucketIsRefusedAndTheVertexStays() {
    database.transaction(() -> database.command("sql", "INSERT INTO VT SET k = 50"));

    final Throwable thrown = catchThrowable(
        () -> database.transaction(() -> database.command("sql", "MOVE VERTEX (SELECT FROM VT WHERE k = 50) TO BUCKET:VT_0")));

    assertRefusedFor(thrown, "VT_2");
    assertThat(countByKey("VT", 50)).isEqualTo(1);
    assertThat(database.countType("VT", false)).isEqualTo(1);
  }

  // Regression: #14697
  /**
   * The Java move runs in the caller's transaction and deletes the vertex before it creates the copy. The refusal is decided before
   * the delete, so a caller that catches it and commits still has the vertex and its edges. The edge type is not partitioned: an
   * edge of a partitioned type cannot be given its key after the create, which is how a move rebuilds an edge with properties.
   */
  @Test
  void aRefusedJavaMoveInTheCallersTransactionLeavesTheVertexAndItsEdges() {
    database.command("sql", "CREATE EDGE TYPE L");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("VT").set("k", 50).save();
      final MutableVertex b = database.newVertex("VT").set("k", 1).save();
      a.newEdge("L", b).set("w", 7).save();
    });

    database.transaction(() -> {
      final Vertex vertex = database.query("sql", "SELECT FROM VT WHERE k = 50").next().getVertex().orElseThrow();
      final Throwable thrown = catchThrowable(() -> vertex.moveToBucket("VT_0"));
      assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
      assertThat(thrown.getMessage()).contains("maps to bucket 'VT_2'");
    });

    assertThat(countByKey("VT", 50)).isEqualTo(1);
    assertThat(database.countType("L", false)).isEqualTo(1);
    try (final ResultSet rs = database.query("sql", "SELECT out('L').k AS ks FROM VT WHERE k = 50")) {
      assertThat(rs.next().<List<Integer>>getProperty("ks")).containsExactly(1);
    }
  }

  // Regression: #14697
  @Test
  void anEdgeOfAPartitionedTypeIsRefusedInAnotherBucketAndAcceptedInItsOwn() {
    database.transaction(() -> {
      database.newVertex("VT").set("k", 1).save();
      database.newVertex("VT").set("k", 2).save();
    });

    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("sql",
        "CREATE EDGE ET BUCKET ET_0 FROM (SELECT FROM VT WHERE k = 1) TO (SELECT FROM VT WHERE k = 2) SET k = 50")));
    assertRefusedFor(thrown, "ET_2");
    assertThat(database.countType("ET", false)).isEqualTo(0);

    database.transaction(() -> database.command("sql",
        "CREATE EDGE ET BUCKET ET_2 FROM (SELECT FROM VT WHERE k = 1) TO (SELECT FROM VT WHERE k = 2) SET k = 50"));
    assertThat(countByKey("ET", 50)).isEqualTo(1);
  }

  // Regression: #14697
  /**
   * The key the partition routes on is the one the record holds once its defaults are applied, so a key only a DEFAULT sets is
   * checked as well: the named bucket it does not map to is refused, the one it maps to is accepted.
   */
  @Test
  void aKeySetByADefaultIsCheckedAgainstTheNamedBucket() {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.newDocument("TD").save("TD_0")));
    assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
    assertThat(thrown.getMessage()).contains("maps to bucket 'TD_2'");

    database.transaction(() -> database.newDocument("TD").save("TD_2"));
    assertThat(countByKey("TD", 50)).isEqualTo(1);
  }

  // Regression: #14697
  /**
   * A record without a partition key maps to a bucket too (the hash of no value), so it is held to that bucket like any other.
   */
  @Test
  void aRecordWithoutAPartitionKeyIsHeldToTheBucketItMapsTo() {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.newDocument("T").save("T_1")));
    assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
    assertThat(thrown.getMessage()).contains("maps to bucket 'T_0'");

    database.transaction(() -> database.newDocument("T").save("T_0"));
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  // Regression: #14697
  /**
   * The async executor picks a bucket by itself to pick the worker: the caller named no bucket. A record whose key a DEFAULT sets
   * lands in its partition bucket instead of being refused (or, before the fix, being stored in the bucket of the empty key).
   */
  @Test
  void anAsyncCreateWhoseKeyADefaultSetsLandsInItsPartitionBucket() {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final AtomicReference<RID> created = new AtomicReference<>();

    database.async().createRecord(database.newDocument("TD"), record -> created.set(record.getIdentity()), error::set);
    database.async().waitCompletion();

    assertThat(error.get()).isNull();
    assertThat(created.get()).isNotNull();
    assertThat(database.getSchema().getBucketById(created.get().getBucketId()).getName()).isEqualTo("TD_2");
    assertThat(countByKey("TD", 50)).isEqualTo(1);
  }

  // Regression: #14697
  /**
   * The key a DEFAULT sets is applied before the worker is chosen, so the create runs on the worker of the bucket it lands in. An
   * async update of the record submitted from the create's callback is routed by the new RID to that same worker, after the create
   * in its batch, and finds the record.
   */
  @Test
  void anAsyncUpdateChainedFromTheCreateOfADefaultKeyedRecordFindsIt() {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final AtomicReference<RID> updated = new AtomicReference<>();

    database.async().createRecord(database.newDocument("TD"),
        record -> database.async().updateRecord(((MutableDocument) record).set("x", 1), rec -> updated.set(rec.getIdentity()),
            error::set), error::set);
    // twice: the update is queued by the create's callback, possibly behind the marker of the first wait
    database.async().waitCompletion();
    database.async().waitCompletion();

    assertThat(error.get()).isNull();
    assertThat(updated.get()).isNotNull();
    assertThat(database.getSchema().getBucketById(updated.get().getBucketId()).getName()).isEqualTo("TD_2");
  }

  // Regression: #14697
  /**
   * Records whose key a before-create listener sets are all queued on the worker of the empty key's bucket and routed from there
   * into every bucket, while the other workers write records whose key the caller set into the same buckets. Every record must land
   * in the bucket its key maps to, none may fail, and the UNIQUE index must hold every key exactly once.
   */
  @Test
  void asyncCreatesRoutedByAListenerKeyLandInTheirBucketsAlongsideTheOtherWorkers() {
    database.command("sql", "CREATE DOCUMENT TYPE TL BUCKETS 3");
    database.command("sql", "CREATE PROPERTY TL.k INTEGER");
    database.command("sql", "CREATE INDEX ON TL (k) UNIQUE");
    database.command("sql", "ALTER TYPE TL BUCKETSELECTIONSTRATEGY `partitioned('k')`");

    final AtomicInteger listenerKeys = new AtomicInteger(1_000_000);
    database.getSchema().getType("TL").getEvents().registerListener((BeforeRecordCreateListener) record -> {
      final MutableDocument doc = (MutableDocument) record;
      if (doc.get("k") == null)
        doc.set("k", listenerKeys.getAndIncrement());
      return true;
    });

    final int perKind = 1_000;
    final AtomicReference<Throwable> error = new AtomicReference<>();
    for (int i = 0; i < perKind; i++) {
      database.async().createRecord(database.newDocument("TL"), record -> {
      }, error::set);
      database.async().createRecord(database.newDocument("TL").set("k", i), record -> {
      }, error::set);
    }
    database.async().waitCompletion();

    assertThat(error.get()).isNull();
    assertThat(database.countType("TL", false)).isEqualTo(2L * perKind);
    try (final ResultSet rs = database.query("sql", "SELECT k, @rid AS rid FROM TL")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final int key = row.<Number>getProperty("k").intValue();
        final RID rid = row.getProperty("rid");
        assertThat(database.getSchema().getBucketById(rid.getBucketId()).getName()).isEqualTo("TL_" + (key % 3));
      }
    }
    assertThat(countByKey("TL", 1_000_000 + perKind - 1)).isEqualTo(1);
    assertThat(countByKey("TL", perKind - 1)).isEqualTo(1);
  }

  // Regression: #14697
  @Test
  void anAsyncCreateIntoANamedBucketTheKeyDoesNotMapToIsRefused() {
    final AtomicReference<Throwable> error = new AtomicReference<>();

    database.async().createRecord(database.newDocument("T").set("k", 50), "T_0", record -> {
    }, error::set);
    database.async().waitCompletion();

    assertThat(error.get()).isInstanceOf(IllegalArgumentException.class);
    assertThat(error.get().getMessage()).contains("maps to bucket 'T_2'");
    assertThat(database.countType("T", false)).isEqualTo(0);
  }

  // Regression: #14697
  @Test
  void aRoundRobinTypeStillTakesAnyNamedBucket() {
    database.transaction(() -> {
      database.newDocument("RR").set("k", 50).save("RR_0");
      database.newDocument("RR").set("k", 50).save("RR_1");
      database.command("sql", "INSERT INTO BUCKET:RR_2 SET k = 50");
    });

    assertThat(database.countBucket("RR_0")).isEqualTo(1);
    assertThat(database.countBucket("RR_1")).isEqualTo(1);
    assertThat(database.countBucket("RR_2")).isEqualTo(1);
  }

  private static void assertRefusedFor(final Throwable thrown, final String expectedBucket) {
    final IllegalArgumentException refusal = causeOfType(thrown, IllegalArgumentException.class);
    assertThat(refusal).isNotNull();
    assertThat(refusal.getMessage()).contains("maps to bucket '" + expectedBucket + "'");
  }

  private static <T extends Throwable> T causeOfType(final Throwable thrown, final Class<T> type) {
    for (Throwable t = thrown; t != null; t = t.getCause())
      if (type.isInstance(t))
        return type.cast(t);
    return null;
  }

  private long countByKey(final String typeName, final int key) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + typeName + " WHERE k = ?", key)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
