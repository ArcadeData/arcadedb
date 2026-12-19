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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher.procedures.periodic;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.utility.DedicatedThreadPool;

/**
 * JVM-wide dedicated executor for the statements of the background jobs of {@code apoc.periodic.submit}, {@code repeat} and {@code countdown} (issue #14009). Lazy singleton;
 * daemon threads, sized by {@code arcadedb.opencypher.periodic.jobThreads}. Never the JDK common ForkJoinPool: a job is user text of unbounded duration.
 * <p>
 * <b>Why the queue is UNBOUNDED with no caller-runs policy</b> (a deliberate deviation from the "bounded queue + caller-runs" rule of the {@code engine-concurrency}
 * skill): the submitter is a timer thread ({@link PeriodicJobs}), and caller-runs would run a user statement on it and stop every other job from being scheduled; an HTTP
 * thread never submits here. The queue cannot grow without bound all the same: a job is queued at most once at a time (the next run of a repeating job is scheduled by the
 * run that just ended), and the number of jobs of a database is capped by {@code arcadedb.opencypher.periodic.maxJobs}. {@code queue_depth} is the saturation signal
 * ({@code pool=periodic_job}); {@code queue_capacity_remaining} reports -1 and the caller-runs count stays at zero.
 */
public final class PeriodicJobPool extends DedicatedThreadPool {

  private static final class Holder {
    static final PeriodicJobPool INSTANCE = new PeriodicJobPool();
  }

  private PeriodicJobPool() {
    super("ArcadeDB-PeriodicJob-", autoSizeThreads(GlobalConfiguration.OPENCYPHER_PERIODIC_JOB_THREADS.getValueAsInteger()), UNBOUNDED_QUEUE, SaturationPolicy.NONE,
        DedicatedThreadPool::plainWorker, "Periodic job pool", null);
  }

  public static PeriodicJobPool getInstance() {
    return Holder.INSTANCE;
  }

  /** Runs the task on a worker of the pool. */
  void run(final Runnable task) {
    executor.execute(task);
  }
}
