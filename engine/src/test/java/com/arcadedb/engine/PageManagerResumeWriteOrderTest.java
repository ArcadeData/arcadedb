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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15886: the resume of a suspended database puts the images of a page on disk in commit order.
 * <p>
 * The batches deferred while the resume wrote the backlog used to go back to the TAIL of the flush queue, behind batches
 * committed after them, so the older image of a page was the last one written: a committed update was lost once the page left
 * the read cache.
 * <p>
 * The white-box tests drive a flush thread that is never started, on a page past the end of a real bucket file.
 */
class PageManagerResumeWriteOrderTest extends TestHelper {
  private static final String TYPE        = "ResumeOrder";
  private static final int    PAGE_NUMBER = 3;
  /** Bounds only waits expected to SUCCEED, so a generous value cannot turn a passing run red. */
  private static final long   TIMEOUT_SEC = 60;

  private final List<Thread>               threads = new ArrayList<>();
  private final AtomicReference<Throwable> failure = new AtomicReference<>();
  private       PageManagerFlushThread     flush;
  private       DatabaseInternal           db;
  private       int                        fileId;
  private       int                        pageSize;

  @BeforeEach
  void setUpPipeline() {
    database.getSchema().createDocumentType(TYPE, 1);
    db = (DatabaseInternal) database;
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType(TYPE).getBuckets(false).getFirst();
    fileId = bucket.getFileId();
    pageSize = bucket.getPageSize();
    flush = new PageManagerFlushThread(PageManager.INSTANCE, new ContextConfiguration());
  }

  @AfterEach
  void cleanUp() throws InterruptedException {
    PageManager.setPageWriteFaultInjector(null);
    for (final Thread thread : threads) {
      thread.interrupt();
      thread.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SEC));
    }
  }

  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    // The white-box tests write fabricated pages in the bucket
    return false;
  }

  @Test
  void aBatchDeferredDuringTheResumeIsWrittenBeforeOneQueuedBehindIt() throws Exception {
    flush.setSuspended(db, true);
    schedule(1);
    poll();
    flush.testHookAfterDeferredBacklogSnapshot = () -> {
      schedule(2);
      poll();
      // Committed after version 2 and not polled yet when the resume clears the suspension
      schedule(3);
    };
    flush.setSuspended(db, false);

    assertThat(versionOnDisk()).as("everything deferred is on disk when the resume returns").isEqualTo(2);
    assertThat(flush.isSuspended(db)).isFalse();
    assertThat(flush.getDeferredRAMBytesOf(db)).isZero();

    drain();
    assertThat(versionOnDisk()).as("the newest committed image must be the last one written").isEqualTo(3);
    assertThat(flush.pageIndex.pendingOf(db)).isZero();
    assertThat(flush.slotsUsedBy(db)).isZero();
  }

  /** The newer batch is already in the hands of the flush thread, out of the queue, while the resume writes the deferred ones. */
  @Test
  void aBatchPolledWhileTheResumeWritesTheLastDeferredOnesWaitsForThem() throws Exception {
    final CountDownLatch writing = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    final Thread resumer = resumeHeldWhileItWritesVersion2(writing, goOn);
    assertThat(writing.await(TIMEOUT_SEC, TimeUnit.SECONDS)).isTrue();

    final Thread flusher = start("test-flusher", this::poll);
    awaitParked(flusher);
    assertThat(flush.nextPagesToFlush.get()).as("version 3 must be the batch in the flush thread's hands").isNotNull();
    // An interrupt is a shutdown request: the batch it holds is still written, and still in order
    flusher.interrupt();
    flusher.join(200);
    assertThat(flusher.isAlive()).as("the flush thread must go on waiting for the resume").isTrue();
    assertThat(versionOnDisk()).isEqualTo(1);

    goOn.countDown();
    join(resumer);
    join(flusher);

    assertThat(versionOnDisk()).isEqualTo(3);
    assertThat(flush.pageIndex.pendingOf(db)).isZero();
  }

  /** A replicated write detaches the pending copies first: it must see the deferred ones or run after they are written. */
  @Test
  void aDetachWaitsForTheLastDeferredBatches() throws Exception {
    final CountDownLatch writing = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    final Thread resumer = resumeHeldWhileItWritesVersion2(writing, goOn);
    assertThat(writing.await(TIMEOUT_SEC, TimeUnit.SECONDS)).isTrue();

    final AtomicReference<Long> onDiskAtDetach = new AtomicReference<>();
    final AtomicReference<List<MutablePage>> detached = new AtomicReference<>();
    final Thread detacher = start("test-detacher", () -> {
      detached.set(flush.detachPendingPages(db, pageId()));
      onDiskAtDetach.set(versionOnDisk());
    });
    detacher.join(200);
    assertThat(detacher.isAlive()).as("a copy is still on its way to the disk").isTrue();

    goOn.countDown();
    join(resumer);
    join(detacher);

    assertThat(onDiskAtDetach.get()).isEqualTo(2);
    assertThat(detached.get()).extracting(MutablePage::getVersion).containsExactly(3L);
  }

  /** Closing the database while the resume writes must not leave the flush thread waiting. */
  @Test
  void aPurgeReleasesTheFlushThreadWaitingForTheResume() throws Exception {
    final CountDownLatch writing = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    final Thread resumer = resumeHeldWhileItWritesVersion2(writing, goOn);
    assertThat(writing.await(TIMEOUT_SEC, TimeUnit.SECONDS)).isTrue();

    final Thread flusher = start("test-flusher", this::poll);
    awaitParked(flusher);

    flush.removeAllPagesOfDatabase(db);
    join(flusher);

    goOn.countDown();
    join(resumer);
    assertThat(flush.isSuspended(db)).isFalse();
    assertThat(flush.deferredRAMDriftRepairs.get()).isZero();
  }

  /**
   * The same order through real commits and the real flush thread, which a page write of another database keeps busy while the
   * resume clears the suspension: the committed update must survive a reopen.
   */
  @Test
  void aCommittedUpdateSurvivesAResumeWithNewerBatchesQueued() throws Exception {
    final PageManager pageManager = db.getPageManager();
    final PageManagerFlushThread realFlush = pageManager.getFlushThread();
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(TYPE).set("v", 0).save().getIdentity());

    final String otherPath = "target/databases/" + getClass().getSimpleName() + "-other";
    TestHelper.dropDatabase(otherPath);
    final Database other = TestHelper.createDatabase(otherPath);
    final CountDownLatch otherIsWriting = new CountDownLatch(1);
    final CountDownLatch otherMayGoOn = new CountDownLatch(1);
    try {
      other.getSchema().createDocumentType(TYPE, 1);
      assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(other)).isTrue();

      realFlush.testHookAfterDeferredBacklogSnapshot = () -> {
        update(rid[0], 2);
        awaitTrue(() -> realFlush.hasDeferredBatches(db) && realFlush.queue.isEmpty() && realFlush.nextPagesToFlush.get() == null);

        PageManager.setPageWriteFaultInjector(pageId -> {
          if (Thread.currentThread() == realFlush && other.equals(pageId.getDatabase())) {
            otherIsWriting.countDown();
            await(otherMayGoOn);
          }
        });
        other.transaction(() -> other.newDocument(TYPE).set("v", 0).save());
        await(otherIsWriting);

        update(rid[0], 3);
      };
      pageManager.suspendFlushAndExecute(db, () -> update(rid[0], 1));

      otherMayGoOn.countDown();
      assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();
    } finally {
      otherMayGoOn.countDown();
      realFlush.testHookAfterDeferredBacklogSnapshot = null;
      PageManager.setPageWriteFaultInjector(null);
      other.drop();
    }

    reopenDatabase();
    assertThat(database.lookupByRID(rid[0], true).asDocument().getInteger("v")).isEqualTo(3);
  }

  /**
   * Resumes on another thread with version 1 in the backlog, version 2 deferred while it is written and version 3 queued, and
   * holds the resume at the write of version 2.
   */
  private Thread resumeHeldWhileItWritesVersion2(final CountDownLatch writing, final CountDownLatch goOn) {
    flush.setSuspended(db, true);
    schedule(1);
    poll();
    flush.testHookAfterDeferredBacklogSnapshot = () -> {
      schedule(2);
      poll();
      schedule(3);
    };
    final int[] writes = new int[1];
    final Thread[] resumer = new Thread[1];
    PageManager.setPageWriteFaultInjector(pageId -> {
      if (Thread.currentThread() == resumer[0] && pageId.getFileId() == fileId && ++writes[0] == 2) {
        writing.countDown();
        await(goOn);
      }
    });
    resumer[0] = new Thread(() -> guarded(() -> flush.setSuspended(db, false)), "test-resumer");
    threads.add(resumer[0]);
    resumer[0].start();
    return resumer[0];
  }

  private void update(final RID rid, final int value) {
    database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("v", value).save());
  }

  private PageId pageId() {
    return new PageId(db, fileId, PAGE_NUMBER);
  }

  private void schedule(final int version) {
    final MutablePage page = new MutablePage(pageId(), pageSize, new byte[pageSize], version, 0);
    // The version goes in the page header, where versionOnDisk() reads it, as a commit writes it
    page.updateMetadata();
    try {
      flush.scheduleFlushOfPages(new ArrayList<>(List.of(page)));
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  private void poll() {
    try {
      flush.flushPagesFromQueueToDisk(null, 1_000L);
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private void drain() {
    while (!flush.queue.isEmpty())
      poll();
  }

  /** Read from the file itself: the read cache and the flush index would answer the newest image whatever the file holds. */
  private long versionOnDisk() {
    try {
      final CachedPage page = new CachedPage(PageManager.INSTANCE, pageId(), pageSize);
      ((PaginatedComponentFile) db.getFileManager().getFile(fileId)).read(page);
      page.loadMetadata();
      return page.getVersion();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private Thread start(final String name, final Runnable body) {
    final Thread thread = new Thread(() -> guarded(body), name);
    threads.add(thread);
    thread.start();
    return thread;
  }

  private void guarded(final Runnable body) {
    try {
      body.run();
    } catch (final Throwable e) {
      failure.compareAndSet(null, e);
    }
  }

  private void join(final Thread thread) throws InterruptedException {
    thread.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SEC));
    assertThat(thread.isAlive()).as("'%s' must have ended", thread.getName()).isFalse();
    assertThat(failure.get()).isNull();
  }

  /** Waits for the flush thread to hold a polled batch and be parked with it, rather than on the empty queue. */
  private void awaitParked(final Thread thread) {
    awaitTrue(() -> !thread.isAlive() || flush.nextPagesToFlush.get() != null && thread.getState() == Thread.State.TIMED_WAITING);
    assertThat(thread.isAlive()).as("'%s' must be waiting for the resume", thread.getName()).isTrue();
  }

  private static void awaitTrue(final BooleanSupplier condition) {
    final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(TIMEOUT_SEC);
    while (!condition.getAsBoolean()) {
      // noopengrep: test-asserts-raw-wall-clock - a hang detector for a polled condition, no latency of the code under test is bounded
      assertThat(System.currentTimeMillis()).as("the condition was never met").isLessThan(deadline);
      Thread.onSpinWait();
    }
  }

  private static void await(final CountDownLatch latch) {
    try {
      if (!latch.await(TIMEOUT_SEC, TimeUnit.SECONDS))
        throw new IllegalStateException("latch never released");
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }
}
