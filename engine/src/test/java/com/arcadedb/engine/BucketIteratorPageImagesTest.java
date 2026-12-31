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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.query.ParallelScanProducerPool;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.select.SelectIterator;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Regression tests for issue #15811: a record that fits its page is a view of the page image, so the batch a bucket scan reads ahead
 * keeps the whole image in the heap once the page cache has let it go. The scan counted nothing for it: with one 40 KB record per 64 KB
 * page a single iterator held 1,024 pages, 64 MB, that neither {@link GlobalConfiguration#QUERY_BATCH_MAX_BYTES} nor {@link
 * GlobalConfiguration#QUERY_SCAN_READ_AHEAD_MAX_RAM} saw.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class BucketIteratorPageImagesTest extends TestHelper {
  private static final int  PAGE_BYTES     = 64 * 1024;
  // ONE RECORD PER PAGE
  private static final int  WIDE_RECORDS   = 100;
  private static final int  WIDE_PAYLOAD   = 40 * 1024;
  // SOME DOZENS OF RECORDS PER PAGE
  private static final int  NARROW_RECORDS = 1_000;
  private static final int  NARROW_PAYLOAD = 1024;
  // MORE RECORDS ON A PAGE THAN A BATCH TAKES
  private static final int  TINY_RECORDS   = 5_000;
  private static final long BATCH_BYTES    = 4L * PAGE_BYTES;

  private Object previousPool;
  private long   baseline;

  @BeforeEach
  void setUpFixture() {
    previousPool = GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.getValue();
    GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.setValue(64L);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_BATCH_MAX_BYTES, BATCH_BYTES);

    createType("Wide", WIDE_RECORDS, WIDE_PAYLOAD);
    createType("Narrow", NARROW_RECORDS, NARROW_PAYLOAD);
    createType("Tiny", TINY_RECORDS, 0);
    baseline = settledPool();
  }

  @AfterEach
  void restorePool() {
    GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.setValue(previousPool);
  }

  @Test
  void aBatchOfRecordsOnTheirOwnPageEndsByThePagesItKeeps() {
    assertThat(bucket("Wide").getTotalPages()).as("one record per page").isGreaterThanOrEqualTo(WIDE_RECORDS);

    final Iterator<Record> scan = bucket("Wide").iterator();
    final long before = recordsRead();
    assertThat(scan.hasNext()).isTrue();
    assertThat(recordsRead() - before).isEqualTo(BATCH_BYTES / PAGE_BYTES);
    assertThat(held()).as("the page images of the batch are held in the pool").isEqualTo(BATCH_BYTES);

    assertThat(((BucketIterator) scan).getBudgetShrunkBatches()).as("the setting ends the batch, not memory pressure").isZero();
    assertEveryRecordOnce(scan, WIDE_RECORDS, true);
    assertThat(held()).as("nothing is held once the scan is over").isLessThanOrEqualTo(0L);
  }

  @Test
  void backwardScansAndScansOfPositionsAreBoundedToo() {
    for (final String type : new String[] { "Wide", "Narrow", "Tiny" }) {
      final int records = recordsOf(type);

      final Iterator<Record> backward = bucket(type).inverseIterator();
      assertThat(backward.hasNext()).isTrue();
      assertThat(held()).isGreaterThan(0L).isLessThanOrEqualTo(BATCH_BYTES);
      assertEveryRecordOnce(backward, records, false);
      assertThat(held()).isLessThanOrEqualTo(0L);

      final long[] positions = positions(type);
      final Iterator<Record> byPosition = bucket(type).iterator(positions, 0, positions.length);
      assertThat(byPosition.hasNext()).isTrue();
      assertThat(held()).isGreaterThan(0L).isLessThanOrEqualTo(BATCH_BYTES);
      assertEveryRecordOnce(byPosition, records, true);
      assertThat(held()).isLessThanOrEqualTo(0L);
    }
  }

  /** The concern of #9404: a full pool must not turn a scan of small records into batches of one record. */
  @Test
  void aFullPoolReadsSmallRecordsAPageAtATime() {
    final long[] positions = positions("Narrow");
    final int pages = bucket("Narrow").getTotalPages();
    final long firstPage = recordsOnPage(positions, 0);
    final long lastPage = recordsOnPage(positions, pages - 1);
    assertThat(firstPage).isGreaterThan(10L);

    final ScanReadAheadBudget.Reservation others = ScanReadAheadBudget.newReservation(this);
    others.reserve(512L * 1024 * 1024);
    try {
      assertThat(ScanReadAheadBudget.getAvailableBytes()).isZero();

      final BucketIterator forward = (BucketIterator) bucket("Narrow").iterator();
      assertFirstBatch(forward, firstPage);
      assertEveryRecordOnce(forward, NARROW_RECORDS, true);
      // THE LAST PAGE ENDS THE SCAN, NOT THE PRESSURE
      assertThat(forward.getBudgetShrunkBatches()).isEqualTo(pages - 1);

      final BucketIterator backward = (BucketIterator) bucket("Narrow").inverseIterator();
      assertFirstBatch(backward, lastPage);
      assertEveryRecordOnce(backward, NARROW_RECORDS, false);
      assertThat(backward.getBudgetShrunkBatches()).isEqualTo(pages - 1);

      final BucketIterator byPosition = bucket("Narrow").iterator(positions, 0, positions.length);
      assertFirstBatch(byPosition, firstPage);
      assertEveryRecordOnce(byPosition, NARROW_RECORDS, true);
      assertThat(byPosition.getBudgetShrunkBatches()).isEqualTo(pages - 1);
    } finally {
      others.release();
    }
  }

  /** The records of a page the transaction wrote are copies of their own: they must not end the batch one by one either. */
  @Test
  void aFullPoolReadsThePagesTheTransactionWroteAPageAtATime() {
    final long firstPage = recordsOnPage(positions("Narrow"), 0);
    final ScanReadAheadBudget.Reservation others = ScanReadAheadBudget.newReservation(this);
    others.reserve(512L * 1024 * 1024);
    try {
      database.transaction(() -> {
        // A DELETE WRITES THE PAGE AT ONCE
        bucket("Narrow").iterator().next().delete();
        final Iterator<Record> scan = bucket("Narrow").iterator();
        assertFirstBatch(scan, firstPage - 1);
        int count = 0;
        for (; scan.hasNext(); scan.next())
          ++count;
        assertThat(count).isEqualTo(NARROW_RECORDS - 1);
      });
    } finally {
      others.release();
    }
  }

  @Test
  void aPageKeptFromTheBatchBeforeCountsAgain() {
    final Iterator<Record> scan = bucket("Tiny").iterator();
    assertThat(scan.hasNext()).isTrue();
    assertThat(recordsOnPage(positions("Tiny"), 0)).as("a page holds more than a batch").isGreaterThan(1_024L);
    assertThat(held()).isEqualTo(PAGE_BYTES);

    // THE SECOND BATCH STARTS IN THE MIDDLE OF THE FIRST PAGE
    for (int i = 0; i < 1_024; i++)
      scan.next();
    assertThat(held()).isGreaterThanOrEqualTo(PAGE_BYTES);
    assertThat(((Document) scan.next()).getInteger("id")).isEqualTo(1_024);
  }

  @Test
  void aPositionedIteratorGoesOnAcrossTheEndOfABatch() throws Exception {
    final long[] positions = positions("Narrow");
    final BucketIterator scan = (BucketIterator) bucket("Narrow").iterator();
    assertThat(scan.hasNext()).isTrue();
    scan.setPosition(database.newRID(bucket("Narrow").getFileId(), positions[5]));
    for (int expected = 5; expected < NARROW_RECORDS; expected++)
      assertThat(((Document) scan.next()).getInteger("id")).isEqualTo(expected);
    assertThat(scan.hasNext()).isFalse();
  }

  @Test
  void pagesThatGiveNoRecordCostNothing() {
    final AfterRecordReadListener nothing = record -> null;
    database.getEvents().registerListener(nothing);
    try {
      final BucketIterator scan = (BucketIterator) bucket("Wide").iterator();
      final long before = recordsRead();
      assertThat(scan.hasNext()).isFalse();
      assertThat(recordsRead() - before).as("one batch crossed every page").isEqualTo(WIDE_RECORDS);
      assertThat(held()).isLessThanOrEqualTo(0L);
    } finally {
      database.getEvents().unregisterListener(nothing);
    }
  }

  @Test
  void aDisabledBoundReadsByCountAndStillHoldsThePagesInThePool() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_BATCH_MAX_BYTES, 0L);
    final Iterator<Record> scan = bucket("Wide").iterator();
    assertFirstBatch(scan, WIDE_RECORDS);
    assertThat(held()).isEqualTo((long) WIDE_RECORDS * PAGE_BYTES);
    assertEveryRecordOnce(scan, WIDE_RECORDS, true);
    assertThat(held()).isLessThanOrEqualTo(0L);
  }

  /** Every scan reserves now, not only one of multi-page records: one a LIMIT stops must not wait for the garbage collector. */
  @Test
  void aScanALimitStopsGivesItsPagesBack() {
    database.command("sql", "CREATE VERTEX TYPE Node BUCKETS 1").close();
    database.command("sql", "CREATE VERTEX TYPE Other BUCKETS 1").close();
    database.command("sql", "CREATE EDGE TYPE Link BUCKETS 1").close();
    database.transaction(() -> {
      for (int i = 0; i < 50; i++)
        database.newVertex("Node").set("id", i).save().asVertex().newEdge("Link",
            database.newVertex("Node").set("id", 1_000 + i).save().asVertex()).save();
    });

    for (final boolean parallel : new boolean[] { false, true }) {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, parallel);
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
      assertGivesBack("sql", "SELECT id FROM Wide LIMIT 1");
      assertGivesBack("sql", "SELECT id FROM Wide WHERE id >= 0 LIMIT 1");
      assertGivesBack("opencypher", "MATCH (n:Node) RETURN n.id AS id LIMIT 1");
      assertGivesBack("opencypher", "MATCH (n:Node) WHERE n.id >= 0 RETURN n.id AS id LIMIT 1");
      assertGivesBack("opencypher", "MATCH ()-[r:Link]->() RETURN r LIMIT 1");
      assertGivesBack("opencypher", "MATCH (n) RETURN n.id AS id LIMIT 1");
      assertGivesBack("opencypher", "MATCH (n:Node|Other) RETURN n.id AS id LIMIT 1");
      // THE SCAN THE OPTIMIZER JOINS ONTO THE ROWS OF AN EARLIER CLAUSE
      assertGivesBack("opencypher", "CALL { RETURN 1 AS x } MATCH (n:Node) RETURN n.id AS id LIMIT 1");
      assertGivesBack("opencypher", "CALL { RETURN 1 AS x } MATCH (n:Node|Other) RETURN n.id AS id LIMIT 1");
      assertGivesBack("opencypher", "CALL { RETURN 1 AS x } MATCH (n) RETURN n.id AS id LIMIT 1");
      // A CLAUSE ORDER THE OPTIMIZER DECLINES, WHICH TAKES THE STEP-BY-STEP PATH: ONE LABEL, TWO AND NONE
      assertGivesBack("opencypher", LegacySteps.FIRST_CLAUSE + "MATCH (n:Node) RETURN n.id AS id LIMIT 1");
      assertGivesBack("opencypher", LegacySteps.FIRST_CLAUSE + "MATCH (n:Node|Other) RETURN n.id AS id LIMIT 1");
      assertGivesBack("opencypher", LegacySteps.FIRST_CLAUSE + "MATCH (n) RETURN n.id AS id LIMIT 1");
    }

    final SelectIterator<Document> limited = database.select().fromType("Wide").limit(1).documents();
    assertThat(limited.hasNext()).isTrue();
    assertThat(held()).isGreaterThan(0L);
    limited.next();
    assertThat(limited.hasNext()).isFalse();
    assertThat(held()).as("a select stopped by its limit").isLessThanOrEqualTo(0L);

    try (final SelectIterator<Document> closed = database.select().fromType("Wide").documents()) {
      assertThat(closed.hasNext()).isTrue();
      assertThat(held()).isGreaterThan(0L);
    }
    assertThat(held()).as("a select closed before its end").isLessThanOrEqualTo(0L);

    assertThat(database.select().fromType("Wide").exists()).isTrue();
    assertThat(held()).as("a select stopped at the first match").isLessThanOrEqualTo(0L);
  }

  /** The workers of a parallel select read on for a while after the caller closed it: they give back what they read last. */
  @Test
  void aParallelSelectClosedEarlyGivesItsPagesBack() {
    database.getSchema().createDocumentType("Spread", 4, PAGE_BYTES);
    final String text = "x".repeat(WIDE_PAYLOAD);
    database.transaction(() -> {
      for (int i = 0; i < 4 * WIDE_RECORDS; i++)
        database.newDocument("Spread").set("id", i, "payload", text).save();
    });
    // KEPT REACHABLE, SO THAT THE GARBAGE COLLECTOR GIVES NOTHING BACK FOR THEM
    final List<SelectIterator<Document>> closed = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      final SelectIterator<Document> select = database.select().fromType("Spread").limit(1).compile().parallel().documents();
      closed.add(select);
      if (i % 2 == 0)
        assertThat(select.hasNext()).isTrue();
      select.close();
    }
    await().atMost(Duration.ofSeconds(20)).until(() -> held() <= 0L);
    assertThat(closed).hasSize(20);
  }

  /** With no worker free the consumer scans the units itself, whole buckets included: a limit must give those back too. */
  @Test
  void aUnitTheConsumerScansItselfGivesItsPagesBack() {
    // THE CONSUMER TAKES ONE ROW AT A TIME, SO THE LIMIT STOPS IT IN THE MIDDLE OF THE FIRST BUCKET
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_MAX_BATCH_BYTES, 1L);
    database.command("sql", "CREATE VERTEX TYPE Spread BUCKETS 4").close();
    final String text = "x".repeat(WIDE_PAYLOAD);
    database.transaction(() -> {
      for (int i = 0; i < 40; i++)
        database.newVertex("Spread").set("id", i, "payload", text).save();
    });
    final CountDownLatch free = new CountDownLatch(1);
    final ParallelScanProducerPool pool = ParallelScanProducerPool.getInstance();
    final List<Future<?>> busy = new ArrayList<>();
    try {
      for (int i = 0; i < pool.getMaxParallelism(); i++)
        busy.add(pool.getExecutorService().submit(() -> free.await(60, TimeUnit.SECONDS)));

      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase((DatabaseInternal) database);
      final ParallelRecordScan scan = ParallelRecordScan.plan(context, "Spread",
          () -> (record, workerContext) -> new ResultInternal(record.asDocument()));
      assertThat(scan).as("a parallel scan").isNotNull();
      final ResultSet rs = scan.pull(context);
      assertThat(rs.hasNext()).isTrue();
      assertThat(held()).isGreaterThan(0L);
      rs.close();
      assertThat(held()).isLessThanOrEqualTo(0L);
    } finally {
      free.countDown();
      for (final Future<?> task : busy)
        task.cancel(true);
    }
  }

  private void assertGivesBack(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      assertThat(rs.hasNext()).isTrue();
      rs.next();
    }
    // THE WORKERS OF A PARALLEL SCAN GIVE THEIRS BACK WHEN THEY SEE THE CANCELLATION
    await(query).atMost(Duration.ofSeconds(20)).until(() -> held() <= 0L);
  }

  private void assertFirstBatch(final Iterator<Record> scan, final long expectedRecords) {
    final long before = recordsRead();
    assertThat(scan.hasNext()).isTrue();
    assertThat(recordsRead() - before).as("records of the first batch").isEqualTo(expectedRecords);
  }

  private static void assertEveryRecordOnce(final Iterator<Record> scan, final int records, final boolean ascending) {
    final List<Integer> ids = new ArrayList<>(records);
    while (scan.hasNext())
      ids.add(((Document) scan.next()).getInteger("id"));
    assertThat(ids).hasSize(records);
    for (int i = 0; i < records; i++)
      assertThat(ids.get(i)).isEqualTo(ascending ? i : records - 1 - i);
  }

  private void createType(final String name, final int records, final int payload) {
    database.getSchema().createDocumentType(name, 1, PAGE_BYTES);
    final String text = "x".repeat(payload);
    database.transaction(() -> {
      for (int i = 0; i < records; i++)
        database.newDocument(name).set("id", i, "payload", text).save();
    });
  }

  private LocalBucket bucket(final String type) {
    return (LocalBucket) database.getSchema().getType(type).getBuckets(false).getFirst();
  }

  private static int recordsOf(final String type) {
    return switch (type) {
      case "Wide" -> WIDE_RECORDS;
      case "Narrow" -> NARROW_RECORDS;
      default -> TINY_RECORDS;
    };
  }

  private long[] positions(final String type) {
    final long[] positions = new long[recordsOf(type)];
    final Iterator<Record> scan = bucket(type).iterator();
    for (int i = 0; i < positions.length; i++)
      positions[i] = scan.next().getIdentity().getPosition();
    return positions;
  }

  private long recordsOnPage(final long[] positions, final int page) {
    long count = 0;
    for (final long position : positions)
      if (position / bucket("Narrow").getMaxRecordsInPage() == page)
        ++count;
    return count;
  }

  private long held() {
    return ScanReadAheadBudget.getReservedBytes() - baseline;
  }

  private long recordsRead() {
    return ((Number) database.getStats().get("readRecord")).longValue();
  }

  /** What the pool holds once the scans earlier tests left behind are collected. */
  private static long settledPool() {
    try {
      await().atMost(Duration.ofSeconds(10)).until(() -> {
        System.gc();
        return ScanReadAheadBudget.getReservedBytes() == 0L;
      });
    } catch (final ConditionTimeoutException e) {
      // SOMETHING ELSE IN THE JVM HOLDS READ-AHEAD: held() MEASURES FROM WHAT IT HOLDS
    }
    return ScanReadAheadBudget.getReservedBytes();
  }
}
