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
package com.arcadedb.engine.timeseries;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.schema.LocalTimeSeriesType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A type rename moves its files inside the schema recording session that publishes it, so under the database write lock (issue
 * #15037). A TIMESERIES shard moves its files under its rewrite mutex, which a compaction, a merge or a downsample holds while it takes
 * a database lock (the transactions of its phases). A rename that took the mutex under the write lock would wait for a compaction
 * that waits for it: the rename owns the mutex of every shard BEFORE the session instead, the order of every other rewrite.
 * <p>
 * Here a thread holds the rewrite mutex of the second shard, the way a compaction does between its phases, the rename is started and
 * left queued on that mutex, and the thread then asks for the database read lock, as the compaction's next phase does. The read lock
 * has to be granted: the rename must not hold the write lock while it waits for a shard. The waits are hang detectors, not latency
 * bounds.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesRenameLockOrderTest extends TestHelper {
  private static final String OLD = "Ts15037";
  private static final String NEW = "Ts15037Renamed";

  // Regression: #15037
  @Test
  @Timeout(180)
  void aRenameWaitingForTheMutexOfAShardHoldsNoDatabaseLock() throws Exception {
    database.command("sql",
        "CREATE TIMESERIES TYPE " + OLD + " TIMESTAMP ts PRECISION MILLISECOND TAGS (host STRING) FIELDS (v DOUBLE) SHARDS 2");
    for (int i = 0; i < 20; i++)
      database.command("sql", "INSERT INTO " + OLD + " SET ts = ?, host = ?, v = ?", 1000L * (i + 1), "h" + (i % 3), (double) i);
    final TimeSeriesEngine engine = ((LocalTimeSeriesType) database.getSchema().getType(OLD)).getEngine();
    engine.compactAll();
    final long samples = engine.countSamples();
    assertThat(samples).isEqualTo(20);

    final TimeSeriesShard second = engine.getShard(1);
    final ExecutorService executor = Executors.newFixedThreadPool(3);
    final CountDownLatch blockerHolds = new CountDownLatch(1);
    final CountDownLatch renameQueued = new CountDownLatch(1);
    try {
      // what a compaction does between two of its phases: it holds the mutex, and its next phase takes a database lock
      final Future<Boolean> blocker = executor.submit(() -> {
        second.acquireRewriteOwnership();
        try {
          blockerHolds.countDown();
          renameQueued.await(60, TimeUnit.SECONDS);
          final Future<Object> readLock = executor.submit(() -> ((DatabaseInternal) database).executeInReadLock(() -> null));
          try {
            readLock.get(30, TimeUnit.SECONDS);
            return true;
          } catch (final TimeoutException e) {
            // the rename holds the write lock while it waits for this mutex: given back anyway, so the test ends instead of hanging
            return false;
          }
        } finally {
          second.releaseRewriteOwnership();
        }
      });
      assertThat(blockerHolds.await(60, TimeUnit.SECONDS)).as("the blocker holds the rewrite of the second shard").isTrue();

      final Future<Object> rename = executor.submit(() -> {
        DatabaseContext.INSTANCE.init((DatabaseInternal) database);
        try {
          return database.command("sql", "ALTER TYPE " + OLD + " NAME " + NEW);
        } finally {
          DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
        }
      });

      assertThat(awaitQueuedOnTheMutex(second, rename)).as("the rename is queued on the rewrite mutex of the second shard").isTrue();
      renameQueued.countDown();

      assertThat(blocker.get(120, TimeUnit.SECONDS))
          .as("a database lock granted to the holder of a shard's mutex while the rename waits for that mutex").isTrue();
      rename.get(120, TimeUnit.SECONDS);
    } finally {
      renameQueued.countDown();
      executor.shutdownNow();
      executor.awaitTermination(60, TimeUnit.SECONDS);
    }

    assertThat(database.getSchema().existsType(NEW)).isTrue();
    assertThat(database.getSchema().existsType(OLD)).isFalse();
    final TimeSeriesEngine renamed = ((LocalTimeSeriesType) database.getSchema().getType(NEW)).getEngine();
    assertThat(renamed.countSamples()).as("samples after the rename").isEqualTo(samples);
    for (int s = 0; s < renamed.getShardCount(); s++)
      assertThat(renamed.getShard(s).getMutableBucket().getName()).isEqualTo(NEW + "_shard_" + s);

    reopenDatabase();
    assertThat(((LocalTimeSeriesType) database.getSchema().getType(NEW)).getEngine().countSamples()).as("samples after a reopen")
        .isEqualTo(samples);
  }

  /** Waits until the thread running {@code running} is queued on the rewrite mutex of {@code shard}; false if it ended or time ran out. */
  private static boolean awaitQueuedOnTheMutex(final TimeSeriesShard shard, final Future<?> running) throws InterruptedException {
    final long deadline = System.nanoTime() + 30_000_000_000L;
    while (!running.isDone() && System.nanoTime() < deadline) {
      if (shard.hasRewriteWaiting())
        return true;
      Thread.sleep(5);
    }
    return false;
  }
}
