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
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15892: under READ_COMMITTED a transaction that wrote a page reads it from its own image, taken at its first write. A record
 * another transaction committed on that page afterwards was found by RID (#12644) but missed by every scan, and the scan then made the
 * commit fail. In every case the transaction inserts k = 2 next to k = 1, and another thread commits k = 3 on the same page.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ReadCommittedScanOwnPageTest extends TestHelper {
  private LocalBucket bucket;

  @BeforeEach
  void createType() {
    database.command("sql", "CREATE DOCUMENT TYPE t BUCKETS 1");
    database.command("sql", "CREATE PROPERTY t.k INTEGER");
    database.transaction(() -> insert(1));
    bucket = (LocalBucket) database.getSchema().getType("t").getBuckets(false).getFirst();
  }

  @Test
  void aScanSeesARowCommittedOnAPageThisTransactionWrote() throws Exception {
    database.begin();
    insert(2);
    final RID committed = commitFromAnotherThread(3);

    assertThat(database.lookupByRID(committed, true).asDocument().getInteger("k")).isEqualTo(3);
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3);
    assertThat(keysOf("SELECT k FROM t ORDER BY @rid DESC")).containsExactly(3, 2, 1);

    database.commit();
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3);
  }

  @Test
  void everyScanOfTheBucketSeesTheRow() throws Exception {
    database.begin();
    insert(2);
    final RID committed = commitFromAnotherThread(3);

    final List<Integer> scanned = new ArrayList<>();
    database.scanType("t", false, record -> scanned.add(record.getInteger("k")));
    assertThat(scanned).containsExactly(1, 2, 3);

    final List<Long> positions = new ArrayList<>();
    bucket.forEachRecordPosition(positions::add);
    assertThat(positions).hasSize(3).contains(committed.getPosition());

    final List<Integer> backwards = new ArrayList<>();
    for (final Iterator<Record> it = bucket.inverseIterator(); it.hasNext(); )
      backwards.add(it.next().asDocument().getInteger("k"));
    assertThat(backwards).containsExactly(3, 2, 1);

    assertThat(bucket.getPlainRecordForAbsoluteReads(committed.getPosition(), new int[2])).isNull();
    database.commit();
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3);
  }

  @Test
  void anIndexedRangeReadInPageOrderSeesTheRow() throws Exception {
    database.command("sql", "CREATE INDEX ON t (k) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 10; i < 300; i++)
        insert(i);
    });

    database.begin();
    insert(300);
    commitFromAnotherThread(301);

    try (final ResultSet rs = database.query("sql", "SELECT sum(k) AS s FROM t WHERE k >= 50 AND k < 500")) {
      assertThat(((Number) rs.next().getProperty("s")).longValue()).isEqualTo(sum(50, 301));
    }
    database.commit();
    assertThat(keysOf("SELECT k FROM t WHERE k >= 299")).containsExactly(299, 300, 301);
  }

  /** The committed record fills a hole that is below the record count of the image. */
  @Test
  void aRowCommittedInAHoleOfTheImageIsSeen() throws Exception {
    database.begin();
    insert(2);
    commitFromAnotherThread(3);
    // Past the committed record count, so the slot of k = 3 becomes a hole of the image
    final RID last = insert(4);

    assertThat(last.getPosition()).isEqualTo(3L);
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3, 4);
    database.commit();
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3, 4);
  }

  @Test
  void aRowTheTransactionDeletedStaysDeleted() throws Exception {
    database.begin();
    insert(2);
    database.command("sql", "DELETE FROM t WHERE k = 1").close();
    commitFromAnotherThread(3);

    assertThat(keysOf("SELECT k FROM t")).containsExactly(2, 3);
    final List<Integer> scanned = new ArrayList<>();
    database.scanType("t", false, record -> scanned.add(record.getInteger("k")));
    assertThat(scanned).containsExactly(2, 3);

    database.commit();
    assertThat(keysOf("SELECT k FROM t")).containsExactly(2, 3);
  }

  /** The record is assembled from the committed pages, and its continuation chunks are no records. */
  @Test
  void aMultiPageRowIsSeenOnceAndWhole() throws Exception {
    final String large = "x".repeat(bucket.getPageSize() * 2);
    database.begin();
    insert(2);
    // Created small and grown in the same transaction, so its head chunk stays on the page this transaction wrote
    final AtomicReference<RID> committed = new AtomicReference<>();
    inAnotherThread(() -> {
      final MutableDocument document = database.newDocument("t").set("k", 3).set("v", "x".repeat(100)).save();
      document.set("v", large).save();
      committed.set(document.getIdentity());
    });
    assertThat(committed.get().getPosition() / bucket.getMaxRecordsInPage()).as("on the page the transaction wrote").isZero();

    int found = 0;
    for (final Iterator<Record> it = database.iterateType("t", false); it.hasNext(); ) {
      final Document document = it.next().asDocument();
      if (document.getInteger("k") == 3) {
        ++found;
        assertThat(document.getString("v")).isEqualTo(large);
      }
    }
    assertThat(found).isEqualTo(1);

    final List<Integer> scanned = new ArrayList<>();
    database.scanType("t", false, record -> scanned.add(record.getInteger("k")));
    assertThat(scanned).containsExactlyInAnyOrder(1, 2, 3);
    database.commit();
    assertThat(keysOf("SELECT k FROM t")).containsExactlyInAnyOrder(1, 2, 3);
  }

  @Test
  void aRepeatableReadTransactionKeepsItsSnapshot() throws Exception {
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    insert(2);
    commitFromAnotherThread(3);

    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2);
    database.rollback();
  }

  /** What the scan did read from the stale image still refuses the commit. */
  @Test
  void aRowUpdatedByAnotherTransactionBeforeTheScanStillConflicts() throws Exception {
    database.begin();
    insert(2);
    commitFromAnotherThread(3);
    inAnotherThread(() -> database.command("sql", "UPDATE t SET k = 10 WHERE k = 1").close());

    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3);
    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(keysOf("SELECT k FROM t")).containsExactly(10, 3);
  }

  @Test
  void aRowDeletedByAnotherTransactionBeforeTheScanStillConflicts() throws Exception {
    database.begin();
    insert(2);
    inAnotherThread(() -> database.command("sql", "DELETE FROM t WHERE k = 1").close());

    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2);
    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(keysOf("SELECT k FROM t")).isEmpty();
  }

  /** A row committed after the scan is the phantom READ_COMMITTED allows, whether or not the image was stale at the scan. */
  @Test
  void aRowCommittedAfterTheScanDoesNotRefuseTheCommit() throws Exception {
    database.begin();
    insert(2);
    commitFromAnotherThread(3);
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3);
    commitFromAnotherThread(4);

    database.commit();
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 2, 3, 4);
  }

  /** The image has no slot to write the row in: the write is refused as a retryable conflict, never lost. */
  @Test
  void anUpdateOfTheRowFoundByTheScanIsNotLost() throws Exception {
    database.begin();
    insert(2);
    commitFromAnotherThread(3);

    assertThatThrownBy(() -> {
      database.command("sql", "UPDATE t SET k = 30 WHERE k = 3").close();
      database.commit();
    }).isInstanceOf(ConcurrentModificationException.class);
    if (database.isTransactionActive())
      database.rollback();
    assertThat(keysOf("SELECT k FROM t")).containsExactly(1, 3);
  }

  @Test
  void aVertexFoundByTheScanIsTraversed() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE V BUCKETS 1");
    database.command("sql", "CREATE EDGE TYPE E BUCKETS 1");
    database.transaction(() -> database.newVertex("V").set("k", 1).save());

    database.begin();
    database.newVertex("V").set("k", 2).save();
    inAnotherThread(() -> database.command("opencypher", "CREATE (:V {k: 3})-[:E]->(:V {k: 4})").close());

    try (final ResultSet rs = database.query("opencypher", "MATCH (a:V)-[:E]->(b:V) RETURN a.k AS a, b.k AS b")) {
      assertThat(rs.next().toMap()).containsEntry("a", 3).containsEntry("b", 4);
      assertThat(rs.hasNext()).isFalse();
    }
    int outgoing = 0;
    for (final Iterator<Record> it = database.iterateType("V", false); it.hasNext(); )
      outgoing += (int) it.next().asVertex().countEdges(Vertex.DIRECTION.OUT, "E");
    assertThat(outgoing).isEqualTo(1);

    database.commit();
    assertThat(keysOf("SELECT k FROM V")).containsExactlyInAnyOrder(1, 2, 3, 4);
  }

  /** A recount in a transaction must not cache a counter that misses the rows its images hide. */
  @Test
  void aRecountInsideTheTransactionCountsTheRow() throws Exception {
    database.begin();
    insert(2);
    commitFromAnotherThread(3);

    bucket.setCachedRecordCount(-1);
    assertThat(bucket.count()).isEqualTo(3L);
    assertThat(bucket.getCachedRecordCount()).isEqualTo(2L);

    database.commit();
    assertThat(bucket.count()).isEqualTo(3L);
  }

  private RID insert(final int k) {
    return database.newDocument("t").set("k", k).save().getIdentity();
  }

  private static long sum(final int from, final int to) {
    long total = 0;
    for (int i = from; i <= to; i++)
      total += i;
    return total;
  }

  private RID commitFromAnotherThread(final int k) throws InterruptedException {
    final AtomicReference<RID> rid = new AtomicReference<>();
    inAnotherThread(() -> rid.set(insert(k)));
    assertThat(rid.get().getPosition() / bucket.getMaxRecordsInPage()).as("on the page the transaction wrote").isZero();
    return rid.get();
  }

  private void inAnotherThread(final Runnable work) throws InterruptedException {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      try {
        database.transaction(work::run);
      } catch (final Throwable e) {
        error.set(e);
      }
    });
    thread.start();
    thread.join();
    assertThat(error.get()).isNull();
  }

  private List<Integer> keysOf(final String query) {
    final List<Integer> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        keys.add(rs.next().getProperty("k"));
    }
    return keys;
  }
}
