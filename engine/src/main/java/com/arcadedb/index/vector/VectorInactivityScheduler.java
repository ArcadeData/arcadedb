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

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The scheduler on which every vector index of the JVM waits for its inactivity window (issue #15591): a timer thread per index is what
 * it replaces, so a server with thousands of indexes held a thread for each one written to.
 * <p>
 * Its threads only decide whether a rebuild is due: no build runs on them, so a long one never holds back the windows of the other
 * indexes. There are two of them, as for the WAL housekeeping of {@code TransactionManager}, so that a task that has to wait for a
 * moment does not hold back all the others either. They are daemon and never shut down: an application that opens and closes databases
 * keeps reusing them. A cancelled task leaves the queue at once, and the index it belongs to with it.
 */
final class VectorInactivityScheduler {
  private static final int THREADS = 2;

  private VectorInactivityScheduler() {
  }

  private static final class Holder {
    private static final ScheduledThreadPoolExecutor INSTANCE = create();

    private static ScheduledThreadPoolExecutor create() {
      final AtomicInteger counter = new AtomicInteger();
      final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(THREADS, runnable -> {
        final Thread thread = new Thread(runnable, "ArcadeDB Vector Inactivity-" + counter.incrementAndGet());
        thread.setDaemon(true);
        return thread;
      });
      executor.setRemoveOnCancelPolicy(true);
      return executor;
    }
  }

  static ScheduledFuture<?> schedule(final Runnable task, final long delayMs) {
    return Holder.INSTANCE.schedule(task, delayMs, TimeUnit.MILLISECONDS);
  }

  /** Test-only: the tasks waiting for their window, those of every index of the JVM. */
  static int queuedTasksForTesting() {
    return Holder.INSTANCE.getQueue().size();
  }
}
