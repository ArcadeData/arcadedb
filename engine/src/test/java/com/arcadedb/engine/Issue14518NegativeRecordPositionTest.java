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
package com.arcadedb.engine;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Iterator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14518
 * <p>
 * A record id with a negative position names no record. Read as a slot it lands in the page header: a delete through a record
 * that was not loaded (as the gRPC DeleteRecord does) zeroed the record count of the first page, so every record of that page
 * was gone while the delete reported success, and a read failed with a raw {@code IndexOutOfBoundsException}.
 */
class Issue14518NegativeRecordPositionTest extends TestHelper {
  private int bucketId;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("D").withTotalBuckets(1).create();
      for (int i = 0; i < 10; i++)
        database.newDocument("D").set("x", i).save();
    });
    bucketId = database.getSchema().getType("D").getBuckets(false).getFirst().getFileId();
  }

  @ParameterizedTest
  @ValueSource(longs = { -1, -2, -5, -2048, -2049, Long.MIN_VALUE })
  void aDeleteOfANegativePositionIsRefusedAndDeletesNothing(final long position) {
    final RID rid = new RID(bucketId, position);
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid, false).delete()))
        .isInstanceOf(RecordNotFoundException.class);
    assertThat(scanned()).isEqualTo(10);
    assertThat(database.countType("D", false)).isEqualTo(10);
  }

  @ParameterizedTest
  @ValueSource(longs = { -1, -5, -100, Long.MIN_VALUE })
  void aReadOfANegativePositionIsNotFound(final long position) {
    final RID rid = new RID(bucketId, position);
    database.transaction(() -> {
      assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
      assertThat(database.existsRecord(rid)).isFalse();
    });
  }

  /**
   * RESTORE takes the position from the statement too: a negative one names page 0 and a slot in the page header, so the write of
   * the "slot" went over the record count of the page.
   */
  @ParameterizedTest
  @ValueSource(longs = { -1, -2, -5, -2048, -2049, Long.MIN_VALUE })
  void aRestoreAtANegativePositionIsRefusedAndWritesNothing(final long position) {
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "RESTORE DOCUMENT D RID {\"@rid\": \"#" + bucketId + ":" + position + "\"} SET x = 99"))).isInstanceOf(
        DatabaseOperationException.class).hasMessageContaining("not a valid record position");

    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(bucketId);
    assertThatThrownBy(() -> database.transaction(
        () -> bucket.restoreRecordAtPosition(position, database.newDocument("D").set("x", 99)))).isInstanceOf(
        DatabaseOperationException.class).hasMessageContaining("not a valid record position");

    assertThat(scanned()).isEqualTo(10);
    assertThat(database.countType("D", false)).isEqualTo(10);
  }

  /**
   * A position past the last page an int can number wraps as a negative one does: page 2^32 is read as page 0, so the position
   * named the live record #N:0.
   */
  @ParameterizedTest
  @ValueSource(longs = { 1L << 31, 1L << 32, (1L << 32) + 1, 1L << 33 })
  void aPositionPastTheAddressablePagesNamesNoRecord(final long page) {
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(bucketId);
    final RID rid = new RID(bucketId, page * bucket.getMaxRecordsInPage());

    database.transaction(() -> {
      assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
      assertThat(database.existsRecord(rid)).isFalse();
    });
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid, false).delete()))
        .isInstanceOf(RecordNotFoundException.class);
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "RESTORE DOCUMENT D RID " + rid + " SET x = 99"))).isInstanceOf(
        DatabaseOperationException.class);

    assertThat(scanned()).isEqualTo(10);
    assertThat(database.countType("D", false)).isEqualTo(10);
  }

  /**
   * The refusal is the one of a record that is not there, so a transaction that catches it goes on and commits what it wrote
   * before.
   */
  @ParameterizedTest
  @ValueSource(longs = { -1, -5, Long.MIN_VALUE })
  void aRefusedPositionLeavesTheTransactionUsable(final long position) {
    final RID rid = new RID(bucketId, position);
    database.transaction(() -> {
      database.newDocument("D").set("x", 100).save();
      assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
      assertThatThrownBy(() -> database.lookupByRID(rid, false).delete()).isInstanceOf(RecordNotFoundException.class);
    });
    assertThat(scanned()).isEqualTo(11);
    assertThat(database.countType("D", false)).isEqualTo(11);
  }

  /**
   * The gRPC DeleteRecord builds the record without loading it, and a vertex or an edge is then deleted through the graph engine
   * (the edge lists of its endpoints, a lightweight edge being told by its negative position) instead of the plain document path:
   * the refusal has to be the same one there, and the graph has to be as it was.
   */
  @ParameterizedTest
  @ValueSource(longs = { -1, -5, -2049, Long.MIN_VALUE })
  void aDeleteOfANegativePositionOfAVertexOrAnEdgeIsRefusedAndLeavesTheGraphIntact(final long position) {
    createGraph();
    for (final String type : new String[] { "V", "E" }) {
      final RID rid = new RID(firstBucketOf(type).getFileId(), position);
      assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid, false).delete())).as(type)
          .isInstanceOf(RecordNotFoundException.class);
    }
    assertGraphIsIntact();
  }

  @ParameterizedTest
  @ValueSource(longs = { 1L << 31, 1L << 32, (1L << 32) + 1 })
  void aDeletePastTheAddressablePagesOfAVertexOrAnEdgeIsRefusedAndLeavesTheGraphIntact(final long page) {
    createGraph();
    for (final String type : new String[] { "V", "E" }) {
      final Bucket bucket = firstBucketOf(type);
      final RID rid = new RID(bucket.getFileId(), page * ((LocalBucket) bucket).getMaxRecordsInPage());
      assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid, false).delete())).as(type)
          .isInstanceOf(RecordNotFoundException.class);
    }
    assertGraphIsIntact();
  }

  private Bucket firstBucketOf(final String type) {
    return database.getSchema().getType(type).getBuckets(false).getFirst();
  }

  /** A path of 10 vertices joined by 9 edges. */
  private void createGraph() {
    database.transaction(() -> {
      database.getSchema().buildVertexType().withName("V").withTotalBuckets(1).create();
      database.getSchema().buildEdgeType().withName("E").withTotalBuckets(1).create();
      MutableVertex previous = database.newVertex("V").set("x", 0).save();
      for (int i = 1; i < 10; i++) {
        final MutableVertex vertex = database.newVertex("V").set("x", i).save();
        previous.newEdge("E", vertex);
        previous = vertex;
      }
    });
    assertGraphIsIntact();
  }

  private void assertGraphIsIntact() {
    // scanned, not countType(): that one answers from the cached counter of the bucket, which a wrong write of a page does not move
    long edges = 0;
    for (final Iterator<Record> it = database.iterateType("E", false); it.hasNext(); it.next())
      edges++;
    assertThat(edges).isEqualTo(9);

    // the edge lists of the vertices, not only the records, are what a wrong delete would have broken
    long vertices = 0;
    long linked = 0;
    for (final Iterator<Record> it = database.iterateType("V", false); it.hasNext(); vertices++)
      linked += it.next().asVertex().countEdges(Vertex.DIRECTION.OUT, "E");
    assertThat(vertices).isEqualTo(10);
    assertThat(linked).isEqualTo(9);
  }

  private int scanned() {
    int n = 0;
    try (final ResultSet rs = database.query("sql", "SELECT x FROM D")) {
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
    }
    return n;
  }
}
