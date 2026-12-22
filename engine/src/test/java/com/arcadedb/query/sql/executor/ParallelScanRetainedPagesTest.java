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
import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.query.ParallelScanProducerPool;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for issue #15315: a row a parallel scan queues for its consumer is a view of its page, so it keeps the whole
 * page image in the heap once the page cache has let it go, however small the record. The read-ahead pool ({@link
 * GlobalConfiguration#QUERY_SCAN_READ_AHEAD_MAX_RAM}) was charged with the size of the record only: with records of a few KB on
 * 64 KB pages and a filter that keeps few of them, a scan held several times the pool, and a 1 GB node ran out of heap.
 * <p>
 * What a scan holds is counted from the outside: the filter, evaluated in the workers, notes the array behind every row it
 * keeps.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ParallelScanRetainedPagesTest extends TestHelper {
  private static final int    PAGE_BYTES    = 64 * 1024;
  private static final int    PAYLOAD_BYTES = 5 * 1024;
  // ABOUT 12 RECORDS PER PAGE, ONE OF THEM KEPT: EVERY PAGE OF THE TYPE HAS A ROW IN THE RESULT
  private static final int    KEEP_EVERY    = 10;
  private static final int    ROWS          = 9_600;
  private static final int    KEPT          = ROWS / KEEP_EVERY;
  private static final int    POOL_MB       = 4;
  private static final int    BATCH_BYTES   = 2 * PAGE_BYTES;

  private final Set<byte[]> retained = Collections.newSetFromMap(new IdentityHashMap<>());
  private       Object      previousPool;

  @BeforeEach
  void setUpFixture() {
    previousPool = GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.getValue();
    GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.setValue((long) POOL_MB);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_MAX_BATCH_BYTES, (long) BATCH_BYTES);

    database.getSchema().createDocumentType("Narrow", 1, PAGE_BYTES);
    final String payload = "x".repeat(PAYLOAD_BYTES);
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newDocument("Narrow").set("id", i, "payload", payload).save();
    });
  }

  @AfterEach
  void restorePool() {
    GlobalConfiguration.QUERY_SCAN_READ_AHEAD_MAX_RAM.setValue(previousPool);
  }

  /** The shape of the rows of a SQL scan, each one backed by its record. */
  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  void anOpenScanOfRecordRowsHoldsNoMorePagesThanThePool() {
    assertHeldPagesAreBoundedAndEveryRowComesBack(ResultInternal::new, null);
  }

  /** The shape of the rows of an openCypher scan, which bind the record to a variable: the pool was not charged for them at all. */
  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  void anOpenScanOfBoundRecordsHoldsNoMorePagesThanThePool() {
    assertHeldPagesAreBoundedAndEveryRowComesBack(document -> new ResultInternal().setProperty("n", document), "n");
  }

  /** All the producers together may take the pool past its limit by a quarter of it, whatever the configured batch. */
  @Test
  void aBatchIsHeldToItsShareOfThePool() {
    final long mb = 1024L * 1024;
    assertThat(ParallelTypeScan.maxBatchBytes(16 * mb, 160 * mb, 20)).isEqualTo(2 * mb);
    // THE CONFIGURED BOUND WINS WHEN IT IS THE SMALLER ONE
    assertThat(ParallelTypeScan.maxBatchBytes(mb, 160 * mb, 20)).isEqualTo(mb);
    assertThat(ParallelTypeScan.maxBatchBytes(1L, 160 * mb, 20)).isEqualTo(1L);
    // A SMALL POOL STILL ADMITS A BATCH OF A FEW PAGES
    assertThat(ParallelTypeScan.maxBatchBytes(16 * mb, mb, 20)).isEqualTo(mb / 2);
    // THE BATCH BOUND DISABLED, THEN THE POOL, THEN BOTH
    assertThat(ParallelTypeScan.maxBatchBytes(0L, 160 * mb, 20)).isEqualTo(2 * mb);
    assertThat(ParallelTypeScan.maxBatchBytes(16 * mb, 0L, 20)).isEqualTo(16 * mb);
    assertThat(ParallelTypeScan.maxBatchBytes(-1L, 0L, 20)).isEqualTo(Long.MAX_VALUE);
  }

  private void assertHeldPagesAreBoundedAndEveryRowComesBack(final Function<Document, Result> rowOf, final String variable) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase((DatabaseInternal) database);
    final ParallelRecordScan scan = ParallelRecordScan.plan(context, "Narrow", () -> (record, workerContext) -> {
      final Document document = record.asDocument();
      return keep(document) ? rowOf.apply(document) : null;
    });
    assertThat(scan).as("a parallel scan").isNotNull();
    try (final ResultSet rs = scan.pull(context)) {
      assertHeldPagesAreBoundedAndEveryRowComesBack(rs, variable);
    }
  }

  private void assertHeldPagesAreBoundedAndEveryRowComesBack(final ResultSet rs, final String variable) {
    assertThat(rs.hasNext()).isTrue();
    assertThat(idOf(rs.next(), variable)).isZero();

    // THE POOL, PLUS FOR EVERY WORKER THE BATCH IT MAY QUEUE PAST THE LIMIT (THE ROOM IS CHECKED BEFORE A BATCH IS LOADED) AND THE
    // PAGE THAT CLOSES IT, PLUS THE SAME FOR THE UNIT THE CONSUMER WAITS ON, ALWAYS ADMITTED, AND FOR THE BATCH THE CONSUMER HAS
    final int workers = ParallelScanProducerPool.getInstance().getMaxParallelism();
    final long bound = POOL_MB * 1024L * 1024 + (workers + 2L) * (BATCH_BYTES + PAGE_BYTES);
    assertThat(bound).as("the fixture is larger than the bound").isLessThan((long) KEPT * PAGE_BYTES / 2);

    assertThat(settledRetainedBytes()).as("bytes of the arrays behind the rows an open scan holds").isLessThanOrEqualTo(bound);

    int expected = KEEP_EVERY;
    while (rs.hasNext()) {
      assertThat(idOf(rs.next(), variable)).isEqualTo(expected);
      expected += KEEP_EVERY;
    }
    assertThat(expected).isEqualTo(ROWS);
  }

  private static int idOf(final Result row, final String variable) {
    return variable == null ? row.<Integer>getProperty("id") : row.<Document>getProperty(variable).getInteger("id");
  }

  private boolean keep(final Document document) {
    if (document.getInteger("id") % KEEP_EVERY != 0)
      return false;
    final byte[] array = ((BaseRecord) document).getBuffer().getContent();
    synchronized (retained) {
      retained.add(array);
    }
    return true;
  }

  /** The bytes of the arrays behind the rows kept so far, once the producers stopped: they are parked on the full pool. */
  private long settledRetainedBytes() {
    final long[] last = { -1L };
    Awaitility.await("the producers stop loading").pollInterval(300, TimeUnit.MILLISECONDS).atMost(60, TimeUnit.SECONDS).until(() -> {
      long now = 0L;
      synchronized (retained) {
        for (final byte[] array : retained)
          now += array.length;
      }
      final boolean settled = now == last[0];
      last[0] = now;
      return settled;
    });
    return last[0];
  }
}
