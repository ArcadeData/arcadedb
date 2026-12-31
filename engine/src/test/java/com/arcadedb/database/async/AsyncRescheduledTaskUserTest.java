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
package com.arcadedb.database.async;

import com.arcadedb.TestHelper;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A task left in the queue of a worker that is going away is handed over to a live one, and is still the work of who submitted it.
 */
class AsyncRescheduledTaskUserTest extends TestHelper {

  @Test
  void aTaskHandedOverByARetiringWorkerKeepsItsSubmitter() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final DatabaseAsyncExecutorImpl async = (DatabaseAsyncExecutorImpl) db.async();
    async.setParallelLevel(2);

    final AtomicReference<DatabaseAsyncExecutorImpl.AsyncThread> retiring = new AtomicReference<>();
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    async.scheduleTask(1, new DatabaseAsyncTask() {
      @Override
      public void execute(final DatabaseAsyncExecutorImpl.AsyncThread worker, final DatabaseInternal ignored) {
        retiring.set(worker);
        AsyncTestTasks.awaitTask(started, release).execute(worker, ignored);
      }
    }, true, 0);
    assertThat(started.await(20, TimeUnit.SECONDS)).isTrue();

    final AtomicReference<SecurityDatabaseUser> ranAs = new AtomicReference<>();
    final AtomicReference<Thread> ranOn = new AtomicReference<>();
    final CountDownLatch executed = new CountDownLatch(1);
    final SubmittedAsyncTask task = new SubmittedAsyncTask(db, new DatabaseAsyncTask() {
      @Override
      public void execute(final DatabaseAsyncExecutorImpl.AsyncThread worker, final DatabaseInternal ignored) {
        ranAs.set(CallerUser.current(db));
        ranOn.set(worker);
        executed.countDown();
      }
    });
    final SecurityDatabaseUser user = new AsyncTestUser("submitter");
    task.setSubmitter(user);

    final Thread shrink = new Thread(() -> async.setParallelLevel(1), "shrink");
    shrink.start();
    try {
      // the worker is told to exit, then a producer that had already picked it adds its task behind that
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (!retiring.get().queue.contains(DatabaseAsyncExecutorImpl.FORCE_EXIT) && System.nanoTime() < deadline)
        Thread.sleep(5);
      assertThat(retiring.get().queue.contains(DatabaseAsyncExecutorImpl.FORCE_EXIT)).isTrue();
      assertThat(retiring.get().queue.offer(task)).isTrue();
    } finally {
      release.countDown();
      shrink.join(20_000);
    }

    assertThat(executed.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(ranOn.get()).isNotSameAs(retiring.get());
    assertThat(ranAs.get()).isSameAs(user);
  }
}
