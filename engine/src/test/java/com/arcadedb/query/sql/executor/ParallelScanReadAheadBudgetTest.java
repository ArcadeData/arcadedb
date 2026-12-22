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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.engine.ScanReadAheadBudget;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.query.ParallelScanProducerPool;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for issue #15491: the rows the producers of a parallel type scan queue for its consumer are read ahead
 * of the query, and are charged to the JVM-wide read-ahead pool ({@link GlobalConfiguration#QUERY_SCAN_READ_AHEAD_MAX_RAM}).
 * Before, every unit of a scan had a channel of its own of 16 batches, so a scan of wide records left open, or slower to
 * consume than its producers, held about the whole type in the heap, and two of them ran a 1 GB node out of heap.
 * <p>
 * What a scan holds is measured from the outside, by counting the records its producers load: a record is loaded once,
 * when it is put in a batch, so the records loaded and not yet handed out are the ones a channel holds.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ParallelScanReadAheadBudgetTest extends TestHelper {
  private static final int ROWS          = 500;
  // WIDER THAN A PAGE: A RECORD IS ASSEMBLED IN A BUFFER OF ITS OWN, WHICH THE BUCKET SCAN UNDER EVERY WORKER CHARGES TO THE POOL
  // TOO, SO ITS OWN READ-AHEAD SHRINKS TO ONE RECORD ONCE THE POOL IS FULL
  private static final int PAYLOAD_BYTES = 70 * 1024;
  // THE POOL, 1 MB: 14 RECORDS OF THE FIXTURE
  private static final int POOL_MB       = 1;
  // A BATCH CLOSES ONCE IT HOLDS 64 KB: ONE RECORD OF THE FIXTURE
  private static final int BATCH_BYTES   = 64 * 1024;

  private final AtomicInteger loaded = new AtomicInteger();
  private final AfterRecordReadListener counter = record -> {
    loaded.incrementAndGet();
    return record;
  };
  private Object previousPool;

  @BeforeEach
  void setUpFixture() {
    previousPool = GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.getValue();
    GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.setValue((long) POOL_MB);

    // SMALL UNITS, SO THE TYPE IS CUT IN MANY OF THEM: ONE CHANNEL EACH
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_MAX_BATCH_BYTES, (long) BATCH_BYTES);

    database.getSchema().createDocumentType("Wide", 1);
    final char[] chars = new char[PAYLOAD_BYTES];
    Arrays.fill(chars, 'x');
    final String payload = new String(chars);
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newDocument("Wide").set("id", i, "payload", payload).save();
    });
    database.getEvents().registerListener(counter);
  }

  @AfterEach
  void restorePool() {
    if (database != null && database.isOpen())
      database.getEvents().unregisterListener(counter);
    GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.setValue(previousPool);
  }

  /**
   * A scan read one row and left open: its producers queue rows until the pool is full, not the whole type.
   */
  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  void anOpenScanHoldsNoMoreThanThePool() {
    assertThat(explain()).contains("(parallel)");
    try (final ResultSet rs = database.query("sql", "SELECT id, payload FROM Wide")) {
      assertThat(rs.hasNext()).isTrue();
      rs.next();
      final int buffered = settledLoads() - 1;
      assertThat(buffered).as("rows queued by the producers of an open scan, at most %d", boundInRows(1)).isLessThanOrEqualTo(boundInRows(1));
    }
  }

  /**
   * Two scans open at once share one pool, and one of them still runs to the end while the other holds all of it: the
   * producer of the unit a consumer waits on always gets to queue, so a full pool never wedges a scan.
   */
  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  void concurrentScansShareThePoolAndEachStillCompletes() {
    final long reservedBefore = ScanReadAheadBudget.getReservedBytes();
    try (final ResultSet first = database.query("sql", "SELECT id, payload FROM Wide");
        final ResultSet second = database.query("sql", "SELECT id, payload FROM Wide")) {
      assertThat(first.hasNext()).isTrue();
      first.next();
      assertThat(second.hasNext()).isTrue();
      second.next();

      final int buffered = settledLoads() - 2;
      assertThat(buffered).as("rows queued by the producers of two open scans, at most %d", boundInRows(2))
          .isLessThanOrEqualTo(boundInRows(2));

      // THE FIRST SCAN RUNS TO ITS END WHILE THE SECOND, LEFT OPEN, HOLDS THE POOL
      assertThat(drain(first)).isEqualTo(ROWS - 1);
      assertThat(drain(second)).isEqualTo(ROWS - 1);
    }

    // EVERY BYTE GOES BACK TO THE POOL ONCE THE SCANS ARE DONE
    Awaitility.await("the scans give their bytes back").atMost(30, TimeUnit.SECONDS)
        .until(() -> ScanReadAheadBudget.getReservedBytes() <= reservedBefore);
  }

  /** A scan of a type far larger than the pool returns every row, in the order of the sequential scan. */
  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  void aScanLargerThanThePoolReturnsEveryRowInOrder() {
    try (final ResultSet rs = database.query("sql", "SELECT id FROM Wide")) {
      int expected = 0;
      while (rs.hasNext())
        assertThat(rs.next().<Integer>getProperty("id")).isEqualTo(expected++);
      assertThat(expected).isEqualTo(ROWS);
    }
  }

  /**
   * The most records {@code scans} open scans may hold loaded: the pool, plus for every worker of every scan a batch (one
   * record here) it may have queued past the limit (the room is checked before a batch is loaded), a batch it holds, and
   * the read-ahead of the bucket scan under it, plus one batch of the unit the consumer waits on, which is always admitted.
   * Without the pool, a scan held the whole type.
   */
  private static int boundInRows(final int scans) {
    final int poolRows = POOL_MB * 1024 * 1024 / PAYLOAD_BYTES + 1;
    final int workers = ParallelScanProducerPool.getInstance().getMaxParallelism();
    final int bound = poolRows + scans * (4 * workers + 1);
    // THE TEST MEANS SOMETHING ONLY IF THE BOUND IS WELL UNDER WHAT AN UNBOUNDED SCAN HOLDS: THE WHOLE TYPE
    assertThat(bound).as("the fixture is larger than the bound").isLessThan(scans * ROWS / 2);
    return bound;
  }

  /** The records loaded so far, once the producers stopped loading more: they are parked on the full pool. */
  private int settledLoads() {
    final int[] last = { -1 };
    Awaitility.await("the producers stop loading").pollInterval(300, TimeUnit.MILLISECONDS).atMost(60, TimeUnit.SECONDS).until(() -> {
      final int now = loaded.get();
      final boolean settled = now == last[0];
      last[0] = now;
      return settled;
    });
    return last[0];
  }

  private static int drain(final ResultSet rs) {
    final Set<Integer> ids = new HashSet<>();
    int count = 0;
    while (rs.hasNext()) {
      ids.add(rs.next().getProperty("id"));
      ++count;
    }
    assertThat(ids).hasSize(count);
    return count;
  }

  private String explain() {
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id, payload FROM Wide")) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }
}
