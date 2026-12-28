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
import java.util.Iterator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #4931: {@code check()} computed record positions with {@code int * int} arithmetic
 * that overflows for buckets beyond 2^31 positions (a 64GB bucket at 64KB pages with the default 2048-slot
 * record table); with {@code fix=true} the overflowed-but-positive RID deleted an innocent record. The
 * arithmetic is extracted into {@link LocalBucket#recordPosition} so the overflow boundary is testable
 * without building a 64GB bucket.
 */
class LocalBucketRecordPositionTest {

  private static final int MAX_RECORDS_IN_PAGE = 2048;

  @Test
  void recordPositionDoesNotOverflowBeyondIntRange() {
    // First page past the int overflow boundary with a 2048-slot table: 1_048_576 * 2048 = 2^31.
    final int overflowPageId = 1_048_576;

    final long position = LocalBucket.recordPosition(overflowPageId, MAX_RECORDS_IN_PAGE, 5);
    assertThat(position).as("position must be computed in long arithmetic")
        .isEqualTo(2_147_483_648L + 5L);

    // The pre-fix int arithmetic wrapped negative here - and a few pages later wrapped back into small
    // POSITIVE values that check(fix=true) would happily delete.
    final int overflowedInt = overflowPageId * MAX_RECORDS_IN_PAGE + 5;
    assertThat((long) overflowedInt).as("the old int arithmetic overflowed at this boundary")
        .isNotEqualTo(position);

    // Deep into the bucket the wrapped value collides with a legitimate early RID: the innocent-record case.
    final long deepPosition = LocalBucket.recordPosition(2_097_152, MAX_RECORDS_IN_PAGE, 42);
    assertThat(deepPosition).isEqualTo(4_294_967_296L + 42L);
    assertThat(2_097_152 * MAX_RECORDS_IN_PAGE + 42).as("the old arithmetic aliased page 2_097_152 slot 42 onto position 42")
        .isEqualTo(42);
  }

  @Test
  void recordPositionMatchesIntArithmeticInsideIntRange() {
    // Inside the int range the widened arithmetic must be identical to the historical values, or existing
    // RIDs would change meaning.
    assertThat(LocalBucket.recordPosition(0, MAX_RECORDS_IN_PAGE, 0)).isEqualTo(0L);
    assertThat(LocalBucket.recordPosition(3, MAX_RECORDS_IN_PAGE, 17)).isEqualTo(3L * 2048 + 17);
    assertThat(LocalBucket.recordPosition(1_000_000, MAX_RECORDS_IN_PAGE, 2047))
        .isEqualTo(1_000_000L * 2048 + 2047);
  }

  /**
   * A record id with a negative position names no record. Read as a slot it lands in the page header: a delete through a record
   * that was not loaded (as the gRPC DeleteRecord does) zeroed the record count of the first page, so every record of that page
   * was gone while the delete reported success, and a read failed with a raw {@code IndexOutOfBoundsException}.
   */
  @Nested
  class NegativeRecordPosition extends TestHelper {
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

    // Regression: #14518
    @ParameterizedTest
    @ValueSource(longs = { -1, -2, -5, -2048, -2049, Long.MIN_VALUE })
    void aDeleteOfANegativePositionIsRefusedAndDeletesNothing(final long position) {
      final RID rid = new RID(bucketId, position);
      assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid, false).delete()))
          .isInstanceOf(RecordNotFoundException.class);
      assertThat(scanned()).isEqualTo(10);
      assertThat(database.countType("D", false)).isEqualTo(10);
    }

    // Regression: #14518
    @ParameterizedTest
    @ValueSource(longs = { -1, -5, -100, Long.MIN_VALUE })
    void aReadOfANegativePositionIsNotFound(final long position) {
      final RID rid = new RID(bucketId, position);
      database.transaction(() -> {
        assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
        assertThat(database.existsRecord(rid)).isFalse();
      });
    }

    // Regression: #14518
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

    // Regression: #14518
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

    // Regression: #14518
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

    // Regression: #14518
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

    // Regression: #14518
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
}
