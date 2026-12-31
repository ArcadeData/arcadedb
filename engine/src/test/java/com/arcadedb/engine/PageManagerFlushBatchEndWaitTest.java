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
import com.arcadedb.database.MutableDocument;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A synchronous write takes the queued copies of its page out of the pending count, the one the flush thread is writing included, so
 * nothing was pending while that write was still to come: {@link PageManager#waitAllPagesOfDatabaseAreFlushed} has to wait for the end of
 * its batch too (issue #15871).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class PageManagerFlushBatchEndWaitTest extends TestHelper {
  /** A hang detector, never a latency bound. */
  private static final Duration HANG = Duration.ofSeconds(60);

  private final CountDownLatch   held    = new CountDownLatch(1);
  private final CountDownLatch   release = new CountDownLatch(1);
  private       DatabaseInternal db;

  @BeforeEach
  void holdACopyThatASynchronousWriteSupersedes() throws Exception {
    db = (DatabaseInternal) database;
    final int fileId = database.getSchema().createDocumentType("Item").getBuckets(false).getFirst().getFileId();
    assertThat(db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db)).isTrue();

    final AtomicBoolean first = new AtomicBoolean(true);
    PageManager.setPageWriteFaultInjector(pageId -> {
      if (pageId.getFileId() == fileId && Thread.currentThread() instanceof PageManagerFlushThread && first.compareAndSet(true, false)) {
        held.countDown();
        try {
          release.await(HANG.toMillis(), TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    });
    final MutableDocument[] item = new MutableDocument[1];
    database.transaction(() -> item[0] = database.newDocument("Item").set("id", 1).save());
    assertThat(held.await(HANG.toMillis(), TimeUnit.MILLISECONDS)).as("the flush thread holds the copy").isTrue();

    database.setAsyncFlush(false);
    database.transaction(() -> item[0].set("id", 2).save());
    database.setAsyncFlush(true);
    await().atMost(HANG).untilAsserted(() -> assertThat(flushThread().pageIndex.pendingOf(db)).as("pages counted as pending").isZero());
  }

  @AfterEach
  void releaseTheFlushThread() {
    release.countDown();
    PageManager.setPageWriteFaultInjector(null);
  }

  @Test
  void theWaitEndsOnlyAfterTheBatchThatHoldsASupersededCopy() throws Exception {
    final CompletableFuture<Boolean> wait = CompletableFuture.supplyAsync(() -> db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db),
        task -> new Thread(task).start());

    await().atMost(HANG).until(() -> flushThread().isABatchWaitedFor(db) || wait.isDone());
    assertThat(wait).as("the wait, with a write still to come").isNotDone();

    release.countDown();
    assertThat(wait.get(HANG.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
    assertThat(flushThread().isABatchWaitedFor(db)).isFalse();
  }

  @Test
  void theWaitGivesUpOnABatchThatDoesNotEnd() {
    final long timeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    database.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, 100L);
    try {
      assertThat(db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db)).isFalse();
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, timeout);
    }
  }

  private static PageManagerFlushThread flushThread() {
    return PageManager.INSTANCE.getFlushThread();
  }
}
