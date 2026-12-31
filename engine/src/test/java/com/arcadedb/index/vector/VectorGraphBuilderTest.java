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
package com.arcadedb.index.vector;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the life of the build pool of a vector index: when it is reused, when it is replaced, and which monitor its creation
 * takes. The graph build moves out of the index (#15592, step 7) and the pool goes with it, but its creation still has to
 * exclude {@link LSMVectorIndex#onSuperseded()} and the starts of the rebuild scheduler, which lock the index instance.
 */
class VectorGraphBuilderTest extends TestHelper {
  private LSMVectorIndex index;

  @BeforeEach
  void createIndex() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V BUCKETS 1");
      database.command("sql", "CREATE PROPERTY V.emb ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON V (emb) LSM_VECTOR METADATA { \"dimensions\": 4, \"similarity\": \"COSINE\" }");
    });
    index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0];
    parallelism(2);
  }

  @Test
  void thePoolIsReusedWhileItsWidthHolds() {
    final ForkJoinPool pool = index.graphBuilder().getOrCreateGraphBuildPool();

    assertThat(pool.getParallelism()).isEqualTo(2);
    assertThat(index.graphBuilder().getOrCreateGraphBuildPool()).isSameAs(pool);
    assertThat(index.graphBuilder().getGraphBuildPoolForTest()).isSameAs(pool);
  }

  @Test
  void aNewWidthReplacesThePoolAndShutsTheOldOneDown() {
    final ForkJoinPool old = index.graphBuilder().getOrCreateGraphBuildPool();
    parallelism(3);

    final ForkJoinPool pool = index.graphBuilder().getOrCreateGraphBuildPool();
    assertThat(pool.getParallelism()).isEqualTo(3);
    assertThat(old.isShutdown()).as("the pool that was replaced").isTrue();
    assertThat(pool.isShutdown()).isFalse();
  }

  @Test
  void aReleaseShutsThePoolDown() {
    final ForkJoinPool pool = index.graphBuilder().getOrCreateGraphBuildPool();

    index.releaseBackgroundResources();

    assertThat(pool.isShutdown()).isTrue();
  }

  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void thePoolIsCreatedUnderTheMonitorOfTheIndex() throws Exception {
    final AtomicReference<ForkJoinPool> created = new AtomicReference<>();
    final Thread builder = new Thread(() -> created.set(index.graphBuilder().getOrCreateGraphBuildPool()), "test-pool-creator");
    builder.setDaemon(true);

    synchronized (index) {
      builder.start();
      while (builder.isAlive() && !waitsForMonitorOf(builder, index))
        TimeUnit.MILLISECONDS.sleep(5);
      assertThat(created.get()).as("created while another thread held the monitor of the index").isNull();
    }
    builder.join();
    assertThat(created.get()).isNotNull();
  }

  private static boolean waitsForMonitorOf(final Thread thread, final Object monitor) {
    final ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
    final LockInfo lock = info != null && info.getThreadState() == Thread.State.BLOCKED ? info.getLockInfo() : null;
    return lock != null && lock.getIdentityHashCode() == System.identityHashCode(monitor)
        && lock.getClassName().equals(monitor.getClass().getName());
  }

  private void parallelism(final int width) {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_PARALLELISM, width);
  }
}
