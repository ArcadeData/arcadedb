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
import com.arcadedb.engine.PageManagerFlushThread.PagesToFlush;
import com.arcadedb.exception.PageSnapshotException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15919: a page whose write failed is kept for a retry. It must not be kept when a synchronous write put a newer image on
 * disk meanwhile, and it must stay readable when it cannot even be registered.
 * <p>
 * The tests of the flush thread and of the resume drive by hand a flush thread of their own, so the one of the database is not
 * involved. The ones of the replay need the one of the database.
 */
class FailedPageRegistrationTest extends TestHelper {
  private PageManagerFlushThread flush;
  private int                    pageSize;

  @AfterEach
  void removeInjector() {
    Thread.interrupted();
    PageManager.setPageWriteFaultInjector(null);
  }

  /**
   * The synchronous write lands after the failed copy was compared with the synchronous writes, and before it is registered: its
   * walk of the pipeline finds the copy nowhere, since the index holds the other pending copy of the page.
   */
  @Test
  void aCopySupersededWhileItIsBeingRegisteredIsNotKept() throws Exception {
    createFlushThread();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = pageBeyondTheEnd(0);
    final MutablePage oldest = page(pageId, 1);
    final MutablePage older = page(pageId, 2);
    final MutablePage newest = page(pageId, 3);
    flush.pageIndex.put(oldest);
    flush.offerBatch(new PagesToFlush(List.of(oldest)), false);
    flush.pageIndex.put(older);
    flush.offerBatch(new PagesToFlush(List.of(older)), false);

    final AtomicInteger writes = new AtomicInteger();
    PageManager.setPageWriteFaultInjector(id -> {
      if (pageId.equals(id) && writes.incrementAndGet() == 1)
        throw new IOException("simulated disk failure");
    });
    flush.testHookBeforeAFailedFlushIsKept = () -> {
      // The steps of a synchronous publication: write, record, take out the older copies
      try {
        assertThat(pageManager.flushPage(newest)).isTrue();
      } catch (final IOException e) {
        throw new IllegalStateException(e);
      }
      flush.recordSyncWrite(newest);
      flush.detachCopiesSupersededBy(newest);
    };

    flush.flushPagesFromQueueToDisk(null, 100L);

    assertThat(writes.get()).as("the failed write, then the synchronous one").isEqualTo(2);
    assertThat(older.isSupersededOnDisk()).as("the queued copy was in reach of the synchronous write").isTrue();
    assertThat(flush.getFailedFlushPageCount()).as("a retry of the older copy would land over the newer image").isZero();
    assertThat(oldest.isSupersededOnDisk()).isTrue();
  }

  @Test
  void aPageThatCannotBeRegisteredAfterAnIOExceptionStaysReadable() throws Exception {
    theBatchSurvivesAFailedRegistration(new IOException("simulated disk failure"), false);
  }

  @Test
  void aPageThatCannotBeRegisteredAfterAnUncheckedExceptionStaysReadable() throws Exception {
    theBatchSurvivesAFailedRegistration(new IllegalArgumentException("simulated failure"), false);
  }

  @Test
  void aDeferredPageThatCannotBeRegisteredAfterAnIOExceptionStaysReadable() throws Exception {
    theResumeSurvivesAFailedRegistration(new IOException("simulated disk failure"), false);
  }

  @Test
  void aDeferredPageThatCannotBeRegisteredAfterAnUncheckedExceptionStaysReadable() throws Exception {
    theResumeSurvivesAFailedRegistration(new IllegalArgumentException("simulated failure"), false);
  }

  @Test
  void aDeferredPageThatCannotBeRegisteredAfterAnIOExceptionOfTheRetryStaysReadable() throws Exception {
    theResumeSurvivesAFailedRegistration(new IOException("simulated disk failure"), true);
  }

  @Test
  void aDeferredPageThatCannotBeRegisteredAfterAnUncheckedExceptionOfTheRetryStaysReadable() throws Exception {
    theResumeSurvivesAFailedRegistration(new IllegalArgumentException("simulated failure"), true);
  }

  /** The retry after an interrupt of the flush thread: it runs on the started thread, the only one whose interrupt is contained. */
  @Test
  void aPageThatCannotBeRegisteredAfterAFailedRetryStaysReadable() throws Exception {
    theBatchSurvivesAFailedRegistration(new IOException("simulated disk failure"), true);
  }

  /** The replay takes the pending copy out of the pipeline to write it: an Error of that write must not lose it. */
  @Test
  void aPageTheReplayCannotWriteStaysReadableAfterAnError() throws Exception {
    theReplayKeepsThePageItCannotWrite(new InternalError("simulated error of the write"), false);
  }

  @Test
  void aPageTheReplayCanNeitherWriteNorRegisterStaysReadable() throws Exception {
    theReplayKeepsThePageItCannotWrite(new IllegalArgumentException("simulated failure"), true);
  }

  /**
   * Issue #16001: a writer the replay does not exclude indexes a newer copy while the replay holds the detached one. The one put back
   * must not replace it: the newer copy leaves the index by identity, so the older one would stay there for good.
   */
  @Test
  void aPageTheReplayPutsBackDoesNotReplaceANewerCopy() throws Exception {
    createFlushThread();
    final DatabaseInternal db = (DatabaseInternal) database;
    final PageManager pageManager = db.getPageManager();
    final PageManagerFlushThread databaseFlush = pageManager.getFlushThread();
    final PageId pageId = pageBeyondTheEnd(0);
    final MutablePage newer = page(pageId, 2);
    final IllegalArgumentException failure = new IllegalArgumentException("simulated failure");

    databaseFlush.setSuspended(db, true);
    try {
      databaseFlush.pageIndex.put(page(pageId, 1));
      PageManager.setPageWriteFaultInjector(id -> {
        if (pageId.equals(id))
          throw failure;
      });
      databaseFlush.testHookBeforeAFailedFlushIsKept = () -> {
        databaseFlush.pageIndex.put(newer);
        throw new InternalError("simulated failure of the registration");
      };

      assertThatThrownBy(() -> pageManager.materializePendingFlushOfPage(db, pageId)).isSameAs(failure);

      assertThat(databaseFlush.pageIndex.get(pageId)).isSameAs(newer);
      assertThat(databaseFlush.pageIndex.hasMissingFromFileOf(db)).as("the file misses the older image").isTrue();
      assertThat(databaseFlush.pageIndex.pendingOf(db)).isEqualTo(1);

      databaseFlush.removeFromFlushIndex(newer);
      assertThat(databaseFlush.getCachedPageFromMutablePageInQueue(pageId)).as("nothing older is left behind").isNull();
      assertThat(databaseFlush.pageIndex.pendingOf(db)).isZero();
    } finally {
      databaseFlush.testHookBeforeAFailedFlushIsKept = null;
      PageManager.setPageWriteFaultInjector(null);
      databaseFlush.detachPendingPages(db, pageId);
      databaseFlush.setSuspended(db, false);
    }
  }

  /** The registration can fail after the copy is recorded: the retry owns the page then, and an index entry would never go away. */
  @Test
  void aPageRecordedByARegistrationThatThenFailsLeavesTheIndex() throws Exception {
    final PageId broken = queueABrokenPageAndAnotherOne(new IOException("simulated disk failure"), false);
    final MutablePage page = flush.pageIndex.get(broken);
    flush.testHookBeforeAFailedFlushIsKept = () -> {
      flush.testHookBeforeAFailedFlushIsKept = null;
      flush.registerFailedFlush(page);
      throw new InternalError("simulated failure after the page was recorded");
    };

    flush.flushPagesFromQueueToDisk(null, 100L);

    assertThat(flush.getFailedFlushPageCount()).isEqualTo(1);
    assertThat(flush.pageIndex.isEmpty()).as("the page is waiting for its retry, not pending").isTrue();
    assertThat(flush.getCachedPageFromMutablePageInQueue(broken)).isNotNull();
  }

  /** The index holds the newest copy of a page: the failure of an older one must be known there, whichever of the two comes first. */
  @Test
  void theFailureOfAnOlderCopyIsKnownUntilANewerOneIsWritten() throws Exception {
    createFlushThread();
    final PageId pageId = pageBeyondTheEnd(0);
    final MutablePage oldest = page(pageId, 1);
    final MutablePage newer = page(pageId, 2);
    final MutablePage newest = page(pageId, 3);
    final AtomicInteger writes = new AtomicInteger();
    PageManager.setPageWriteFaultInjector(id -> {
      if (pageId.equals(id) && writes.incrementAndGet() == 1)
        throw new IOException("simulated disk failure");
    });
    flush.testHookBeforeAFailedFlushIsKept = () -> {
      throw new InternalError("simulated failure of the registration");
    };
    flush.pageIndex.put(oldest);
    flush.offerBatch(new PagesToFlush(List.of(oldest)), false);
    flush.pageIndex.put(newer);
    assertThat(flush.pageIndex.hasMissingFromFileOf(database)).isFalse();

    flush.flushPagesFromQueueToDisk(null, 100L);
    assertThat(flush.pageIndex.hasMissingFromFileOf(database)).as("a newer copy was indexed before the failure").isTrue();

    flush.pageIndex.put(newest);
    assertThat(flush.pageIndex.hasMissingFromFileOf(database)).as("a newer copy is indexed after the failure").isTrue();
    final MutablePage last = page(pageId, 4);
    flush.pageIndex.putAll(List.of(last));
    assertThat(flush.pageIndex.hasMissingFromFileOf(database)).as("the same, for a whole batch").isTrue();

    flush.offerBatch(new PagesToFlush(List.of(last)), false);
    flush.flushPagesFromQueueToDisk(null, 100L);
    assertThat(flush.pageIndex.hasMissingFromFileOf(database)).as("a newer image is in the file").isFalse();
    assertThat(flush.pageIndex.isEmpty()).isTrue();
  }

  /** The rest of the batch is on disk, so a snapshot would hold half a transaction. */
  @Test
  void aSnapshotIsRefusedOverAPageNeitherWrittenNorRegistered() throws Exception {
    createFlushThread();
    final DatabaseInternal db = (DatabaseInternal) database;
    final PageManager pageManager = db.getPageManager();
    final PageManagerFlushThread databaseFlush = pageManager.getFlushThread();
    final PageId pageId = pageBeyondTheEnd(0);
    final Object timeout = db.getConfiguration().getValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    db.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, 200L);
    PageManager.setPageWriteFaultInjector(id -> {
      if (pageId.equals(id))
        throw new IOException("simulated disk failure");
    });
    databaseFlush.testHookBeforeAFailedFlushIsKept = () -> {
      throw new InternalError("simulated failure of the registration");
    };
    try {
      pageManager.writePages(List.of(page(pageId, 1)), true);

      assertThatThrownBy(() -> pageManager.openSnapshot(db).close()).isInstanceOf(PageSnapshotException.class)
          .extracting(e -> ((PageSnapshotException) e).getReason()).isEqualTo(PageSnapshotException.Reason.FLUSH_TIMEOUT);
      assertThat(pageManager.isSnapshotWindowOpen(db)).isFalse();
      assertThat(pageManager.isPageFlushingSuspended(db)).isFalse();
    } finally {
      databaseFlush.testHookBeforeAFailedFlushIsKept = null;
      PageManager.setPageWriteFaultInjector(null);
      // Written now, or the close would wait for it
      pageManager.materializePendingFlushOfPage(db, pageId);
      db.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, timeout);
    }
    pageManager.openSnapshot(db).close();
  }

  private void theReplayKeepsThePageItCannotWrite(final Throwable failure, final boolean registrationFails) throws Exception {
    createFlushThread();
    final DatabaseInternal db = (DatabaseInternal) database;
    final PageManager pageManager = db.getPageManager();
    final PageManagerFlushThread databaseFlush = pageManager.getFlushThread();
    final PageId pageId = pageBeyondTheEnd(0);
    final MutablePage page = page(pageId, 1);

    // Suspended, so the copy stays pending and nothing retries it before the assertions
    databaseFlush.setSuspended(db, true);
    try {
      databaseFlush.pageIndex.put(page);
      PageManager.setPageWriteFaultInjector(id -> {
        if (!pageId.equals(id))
          return;
        if (failure instanceof final Error error)
          throw error;
        throw (RuntimeException) failure;
      });
      if (registrationFails)
        databaseFlush.testHookBeforeAFailedFlushIsKept = () -> {
          throw new InternalError("simulated failure of the registration");
        };

      assertThatThrownBy(() -> pageManager.materializePendingFlushOfPage(db, pageId)).isSameAs(failure);
      assertThat(databaseFlush.getCachedPageFromMutablePageInQueue(pageId)).as("the unwritten page must stay readable").isNotNull();
    } finally {
      databaseFlush.testHookBeforeAFailedFlushIsKept = null;
      PageManager.setPageWriteFaultInjector(null);
      databaseFlush.detachPendingPages(db, pageId);
      databaseFlush.setSuspended(db, false);
    }
  }

  private void theBatchSurvivesAFailedRegistration(final Exception failure, final boolean interruptedFirst) throws Exception {
    final PageId broken = queueABrokenPageAndAnotherOne(failure, interruptedFirst);

    if (interruptedFirst) {
      flush.start();
      flush.join(10_000);
      assertThat(flush.isAlive()).as("an interrupted flush thread shuts down after draining").isFalse();
    } else
      flush.flushPagesFromQueueToDisk(null, 100L);

    assertTheBrokenPageIsReadableAndTheOtherOneWritten(broken);
  }

  private void theResumeSurvivesAFailedRegistration(final Exception failure, final boolean interruptedFirst) throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final PageId broken = queueABrokenPageAndAnotherOne(failure, interruptedFirst);
    flush.setSuspended(db, true);
    flush.flushPagesFromQueueToDisk(null, 100L);
    assertThat(flush.hasDeferredBatches(db)).isTrue();

    if (failure instanceof IOException)
      flush.setSuspended(db, false);
    else
      assertThatThrownBy(() -> flush.setSuspended(db, false)).as("the caller must learn that the resume failed").isSameAs(failure);
    assertThat(Thread.interrupted()).as("the interrupt of the caller is preserved").isEqualTo(interruptedFirst);

    assertTheBrokenPageIsReadableAndTheOtherOneWritten(broken);
    assertThat(flush.isSuspended(db)).isFalse();
    assertThat(flush.getDeferredRAMBytesOf(db)).isZero();
  }

  /** One batch: a page whose write and registration fail, then one that must be written. */
  private PageId queueABrokenPageAndAnotherOne(final Exception failure, final boolean interruptedFirst) {
    createFlushThread();
    final PageId broken = pageBeyondTheEnd(1);
    final MutablePage brokenPage = page(broken, 1);
    final MutablePage next = page(pageBeyondTheEnd(0), 1);
    flush.pageIndex.put(brokenPage);
    flush.pageIndex.put(next);
    flush.offerBatch(new PagesToFlush(List.of(brokenPage, next)), false);

    final AtomicInteger writes = new AtomicInteger();
    PageManager.setPageWriteFaultInjector(id -> {
      if (!broken.equals(id))
        return;
      if (writes.incrementAndGet() == 1 && interruptedFirst) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("simulated interrupt of the write");
      }
      if (failure instanceof final IOException io)
        throw io;
      throw (RuntimeException) failure;
    });
    flush.testHookBeforeAFailedFlushIsKept = () -> {
      // Not an OutOfMemoryError, the likely one: escaping the test, it would take the JVM of the test run down
      throw new InternalError("simulated failure of the registration");
    };
    return broken;
  }

  private void assertTheBrokenPageIsReadableAndTheOtherOneWritten(final PageId broken) throws IOException {
    assertThat(flush.getFailedFlushPageCount()).as("the registration must have failed").isZero();
    assertThat(flush.getCachedPageFromMutablePageInQueue(broken)).as("the unwritten page must stay readable").isNotNull();
    assertThat(flush.pageIndex.pendingOf(database)).as("only the unwritten page is left").isEqualTo(1);
    // The broken page is the one after it, so the file ends right behind the page that must have been written
    final PaginatedComponentFile file = (PaginatedComponentFile) ((DatabaseInternal) database).getFileManager().getFile(broken.getFileId());
    assertThat(file.getSize()).as("the rest of the batch must be written").isEqualTo((long) broken.getPageNumber() * pageSize);
  }

  private void createFlushThread() {
    final DatabaseInternal db = (DatabaseInternal) database;
    db.getSchema().createDocumentType("FlushDoc", 1);
    db.transaction(() -> db.newDocument("FlushDoc").set("v", 1).save());
    db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db);
    pageSize = bucket().getPageSize();
    flush = new PageManagerFlushThread(PageManager.INSTANCE, db.getConfiguration());
  }

  private PaginatedComponent bucket() {
    return (PaginatedComponent) database.getSchema().getType("FlushDoc").getBuckets(false).getFirst();
  }

  private PageId pageBeyondTheEnd(final int offset) {
    return new PageId(database, bucket().getFileId(), bucket().getTotalPages() + offset);
  }

  private MutablePage page(final PageId pageId, final int version) {
    return new MutablePage(pageId, pageSize, new byte[pageSize], version, 0);
  }
}
