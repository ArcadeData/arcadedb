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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A reader that read an image of a page from the file, and is overtaken by a commit of a newer version that is flushed and evicted from the
 * read cache before the reader offers its image, must not put the older image in the cache: the cache answers the version probe of the next
 * commit, and a transaction built on the older image would pass the check and overwrite the committed version (#14184).
 */
class PageManagerStaleLoadedImageTest extends TestHelper {
  private static final long WAIT_S = 30;

  @AfterEach
  void clearHooks() {
    PageManager.TEST_LOADED_IMAGE_HOOK = null;
    PageManager.publishPagesHookForTesting = null;
  }

  /** Window 2: the newer version is committed, flushed and evicted while the reader sits between its file read and its cache put. */
  @Test
  void anImageReadBeforeACommitIsNotCachedOverTheCommittedVersion() throws Exception {
    final RID rid = createRecord();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = pageIdOf(rid);
    final int pageSize = pageSizeOf(rid);

    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).as("the record reached the file").isTrue();
    assertThat(pageManager.getPendingVersionOfPage(pageId)).as("no copy of the page is pending").isEqualTo(-1L);
    final int versionBefore = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
    pageManager.removePageFromCache(pageId);

    final Thread reader = Thread.currentThread();
    final AtomicBoolean fired = new AtomicBoolean();
    PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
      if (Thread.currentThread() != reader || !id.equals(pageId) || !fired.compareAndSet(false, true))
        return;
      // The reader holds the image of the file. Another transaction commits a newer version, which is flushed and evicted from the cache
      // before the reader offers its image
      final Thread writer = new Thread(() -> database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("v", 2).save()));
      writer.start();
      try {
        writer.join(TimeUnit.SECONDS.toMillis(WAIT_S));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      assertThat(writer.isAlive()).as("the writer committed").isFalse();
      assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).as("the commit reached the file").isTrue();
      assertThat(pageManager.getPendingVersionOfPage(pageId)).as("no copy of the page is pending").isEqualTo(-1L);
      pageManager.removePageFromCache(pageId);
    };

    final int firstVersion = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
    assertThat(fired.get()).isTrue();
    PageManager.TEST_LOADED_IMAGE_HOOK = null;

    final int committedVersion = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
    assertThat(firstVersion).as("the reader must not answer with the older image it held").isGreaterThan(versionBefore);
    assertThat(committedVersion).as("the version probe must see the committed version, not the older image the reader held")
        .isGreaterThan(versionBefore);
    assertThat(database.lookupByRID(rid, true).asDocument().getInteger("v")).isEqualTo(2);
  }

  /**
   * Window 1: an asynchronous commit has put its new version in the read cache and not yet handed it to the flush queue when the cache
   * evicts it. A reader loading the page then reads the file's older image, and must not cache it, nor answer the version probe with it
   * once the commit ended.
   */
  @Test
  void anImageReadWhileACommitIsBetweenItsCachePutAndItsEnqueueIsNotCached() throws Exception {
    final RID rid = createRecord();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = pageIdOf(rid);
    final int pageSize = pageSizeOf(rid);

    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    final int versionBefore = pageManager.getMostRecentVersionOfPage(pageId, pageSize);

    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final AtomicReference<Thread> writer = new AtomicReference<>();
      final AtomicReference<Future<Integer>> readerResult = new AtomicReference<>();
      final CountDownLatch readerLoaded = new CountDownLatch(1);
      final Thread[] readerThread = new Thread[1];
      PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
        if (Thread.currentThread() == readerThread[0] && id.equals(pageId))
          readerLoaded.countDown();
      };
      PageManager.publishPagesHookForTesting = () -> {
        if (Thread.currentThread() != writer.get() || readerResult.get() != null)
          return;
        // the commit's version is in the read cache, not yet in the flush queue: the cache evicts it, and a reader loads the page
        final CachedPage published = pageManager.readCache.get(pageId);
        assertThat(published).as("the commit's version is in the read cache").isNotNull();
        assertThat(published.getVersion()).isGreaterThan(versionBefore);
        assertThat(pageManager.getPendingVersionOfPage(pageId)).as("and not yet in the flush queue").isEqualTo(-1L);
        pageManager.removePageFromCache(pageId);
        readerResult.set(executor.submit(() -> {
          readerThread[0] = Thread.currentThread();
          return pageManager.getMostRecentVersionOfPage(pageId, pageSize);
        }));
        try {
          assertThat(readerLoaded.await(WAIT_S, TimeUnit.SECONDS)).as("the reader read the file's image").isTrue();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      };

      executor.submit(() -> {
        writer.set(Thread.currentThread());
        database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("v", 2).save());
      }).get(WAIT_S, TimeUnit.SECONDS);
      PageManager.publishPagesHookForTesting = null;

      assertThat(readerResult.get()).as("the commit ran the hook").isNotNull();
      assertThat(readerResult.get().get(WAIT_S, TimeUnit.SECONDS)).as("the reader must not answer with the older file image")
          .isGreaterThan(versionBefore);
      PageManager.TEST_LOADED_IMAGE_HOOK = null;

      final CachedPage cached = pageManager.readCache.get(pageId);
      if (cached != null)
        assertThat(cached.getVersion()).as("the read cache must not hold the older file image").isGreaterThan(versionBefore);
      assertThat(pageManager.getMostRecentVersionOfPage(pageId, pageSize)).as("the version probe must see the committed version")
          .isGreaterThan(versionBefore);
      assertThat(database.lookupByRID(rid, true).asDocument().getInteger("v")).isEqualTo(2);
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * The replay's materialize of a pending copy: from the detach until the copy reaches the file the newest version is neither in the flush
   * queue nor in the file. A reader that loads the page in that gap reads the file's older image, and must neither cache it nor answer the
   * version probe with it.
   */
  @Test
  void anImageReadWhileTheReplayMaterializesAPendingCopyIsNotServedAsCurrent() throws Exception {
    final RID rid = createRecord();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageManagerFlushThread flushThread = pageManager.getFlushThread();
    final PageId pageId = pageIdOf(rid);
    final int pageSize = pageSizeOf(rid);

    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    final int versionBefore = pageManager.getMostRecentVersionOfPage(pageId, pageSize);

    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      pageManager.suspendFlushAndExecute(database, () -> {
        // the newer version stays pending in the flush pipeline: the file keeps the older one
        database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("v", 2).save());
        assertThat(pageManager.getPendingVersionOfPage(pageId)).as("the commit is pending").isGreaterThan(versionBefore);
        for (int i = 0; i < 3_000 && flushThread.nextPagesToFlush.get() != null; i++)
          Thread.sleep(1);
        assertThat(flushThread.nextPagesToFlush.get()).as("the flush thread is idle").isNull();
        pageManager.removePageFromCache(pageId);

        // holds the materialize between its detach and its file write: it waits for a batch of this database "being written"
        final PageId otherPage = new PageId(database, pageId.getFileId(), Integer.MAX_VALUE);
        final PageManagerFlushThread.PagesToFlush inFlight = new PageManagerFlushThread.PagesToFlush(
            new ArrayList<>(List.of(new MutablePage(otherPage, pageSize))));
        flushThread.nextPagesToFlush.set(inFlight);
        try {
          final Future<?> materialize = executor.submit(() -> {
            pageManager.materializePendingFlushOfPage(database, pageId);
            return null;
          });
          for (int i = 0; i < 3_000 && pageManager.getPendingVersionOfPage(pageId) != -1L; i++)
            Thread.sleep(1);
          assertThat(pageManager.getPendingVersionOfPage(pageId)).as("the pending copy was detached").isEqualTo(-1L);
          assertThat(materialize.isDone()).as("the materialize waits before its file write").isFalse();

          // every attempt of the reader reads the file image and is refused: it then waits for the stripe to go quiet
          final CountDownLatch readerLoaded = new CountDownLatch(PageManager.LOAD_ATTEMPTS);
          final Thread[] readerThread = new Thread[1];
          PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
            if (Thread.currentThread() == readerThread[0] && id.equals(pageId))
              readerLoaded.countDown();
          };
          final Future<Integer> reader = executor.submit(() -> {
            readerThread[0] = Thread.currentThread();
            return pageManager.getMostRecentVersionOfPage(pageId, pageSize);
          });
          assertThat(readerLoaded.await(WAIT_S, TimeUnit.SECONDS)).as("the reader read the file's image on every attempt").isTrue();
          final CachedPage cached = pageManager.readCache.get(pageId);
          if (cached != null)
            assertThat(cached.getVersion()).as("the read cache must not hold the older file image").isGreaterThan(versionBefore);

          flushThread.nextPagesToFlush.compareAndSet(inFlight, null);
          materialize.get(WAIT_S, TimeUnit.SECONDS);
          assertThat(reader.get(WAIT_S, TimeUnit.SECONDS)).as("the reader must not answer with the older file image")
              .isGreaterThan(versionBefore);
        } finally {
          flushThread.nextPagesToFlush.compareAndSet(inFlight, null);
          PageManager.TEST_LOADED_IMAGE_HOOK = null;
        }
      });

      assertThat(pageManager.getMostRecentVersionOfPage(pageId, pageSize)).isGreaterThan(versionBefore);
      assertThat(database.lookupByRID(rid, true).asDocument().getInteger("v")).isEqualTo(2);
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * The replicated apply: an entry is written to the file and published to the read cache, then evicted, while a reader holds the older
   * file image it read before the apply. The reader must not cache that image over the applied version.
   */
  @Test
  void anImageReadBeforeAReplicatedApplyIsNotCachedOverTheAppliedVersion() throws Exception {
    final RID rid = createRecord();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = pageIdOf(rid);
    final int pageSize = pageSizeOf(rid);

    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    final ImmutablePage current = pageManager.getImmutablePage(pageId, pageSize, false, false);
    final int versionBefore = (int) current.getVersion();
    final byte[] content = Arrays.copyOf(current.getContent().array(), pageSize);
    final int contentSize = current.getContentSize();
    pageManager.removePageFromCache(pageId);

    // an entry that rewrites the page, whole, at the next version
    final WALFile.WALPage walPage = new WALFile.WALPage();
    walPage.fileId = pageId.getFileId();
    walPage.pageNumber = pageId.getPageNumber();
    walPage.currentPageVersion = versionBefore + 1;
    walPage.changesFrom = BasePage.PAGE_HEADER_SIZE;
    walPage.changesTo = pageSize - 1;
    walPage.currentPageSize = contentSize;
    walPage.currentContent = new Binary(Arrays.copyOfRange(content, BasePage.PAGE_HEADER_SIZE, pageSize));
    final WALFile.WALTransaction entry = new WALFile.WALTransaction();
    entry.txId = ((DatabaseInternal) database).getTransactionManager().getNextTransactionId();
    entry.timestamp = System.currentTimeMillis();
    entry.pages = new WALFile.WALPage[] { walPage };

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Thread reader = Thread.currentThread();
      final AtomicBoolean fired = new AtomicBoolean();
      PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
        if (Thread.currentThread() != reader || !id.equals(pageId) || !fired.compareAndSet(false, true))
          return;
        // the reader holds the file image: the entry is applied (file write, cache put) and the cache evicts the page
        try {
          assertThat(executor.submit(() -> ((DatabaseInternal) database).getTransactionManager().applyChanges(entry, Map.of(), false))
              .get(WAIT_S, TimeUnit.SECONDS)).as("the entry was applied").isTrue();
        } catch (final Exception e) {
          throw new IllegalStateException(e);
        }
        pageManager.removePageFromCache(pageId);
      };

      final int firstVersion = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
      assertThat(fired.get()).isTrue();
      PageManager.TEST_LOADED_IMAGE_HOOK = null;

      assertThat(firstVersion).as("the reader must not answer with the older image it held").isGreaterThan(versionBefore);
      final CachedPage cached = pageManager.readCache.get(pageId);
      if (cached != null)
        assertThat(cached.getVersion()).as("the read cache must not hold the older file image").isGreaterThan(versionBefore);
      assertThat(pageManager.getMostRecentVersionOfPage(pageId, pageSize)).isEqualTo(versionBefore + 1);
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * "No such page" is an answer like an image: the first version of a NEW page, put in the read cache by an asynchronous commit and evicted
   * before its flush enqueue, is in none of the cache, the queue and the file, and the version probe must not report the page missing.
   */
  @Test
  void aNewPageMissedWhileItsFirstCommitIsBetweenItsCachePutAndItsEnqueueIsNotReportedMissing() throws Exception {
    database.transaction(() -> database.getSchema().createDocumentType("StaleImageNewPage"));
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType("StaleImageNewPage").getBuckets(false).getFirst();
    final PageId pageId = new PageId(database, bucket.getFileId(), 0);
    final int pageSize = bucket.getPageSize();
    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    assertThat(pageManager.getMostRecentVersionOfPage(pageId, pageSize)).as("the page does not exist yet").isZero();

    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final AtomicReference<Thread> writer = new AtomicReference<>();
      final AtomicReference<Future<Integer>> readerResult = new AtomicReference<>();
      final CountDownLatch readerLooked = new CountDownLatch(1);
      final Thread[] readerThread = new Thread[1];
      PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
        if (Thread.currentThread() == readerThread[0] && id.equals(pageId))
          readerLooked.countDown();
      };
      PageManager.publishPagesHookForTesting = () -> {
        if (Thread.currentThread() != writer.get() || readerResult.get() != null || pageManager.readCache.get(pageId) == null)
          return;
        // the new page is in the read cache, not yet in the flush queue nor in the file: the cache evicts it, and a reader probes it
        pageManager.removePageFromCache(pageId);
        readerResult.set(executor.submit(() -> {
          readerThread[0] = Thread.currentThread();
          return pageManager.getMostRecentVersionOfPage(pageId, pageSize);
        }));
        try {
          assertThat(readerLooked.await(WAIT_S, TimeUnit.SECONDS)).as("the reader looked for the page").isTrue();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      };

      executor.submit(() -> {
        writer.set(Thread.currentThread());
        database.transaction(() -> database.newDocument("StaleImageNewPage").set("v", 1).save());
      }).get(WAIT_S, TimeUnit.SECONDS);
      PageManager.publishPagesHookForTesting = null;

      assertThat(readerResult.get()).as("the commit ran the hook with the new page in the cache").isNotNull();
      assertThat(readerResult.get().get(WAIT_S, TimeUnit.SECONDS)).as("the reader must not report the committed page missing")
          .isGreaterThan(0);
      PageManager.TEST_LOADED_IMAGE_HOOK = null;
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * A reader refused on every attempt waits for its stripe to go quiet and then answers, and caches, the image it reads after a quiet
   * look.
   */
  @Test
  void aReaderRefusedOnEveryAttemptWaitsForTheStripeToGoQuiet() throws Exception {
    final RID rid = createRecord();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = pageIdOf(rid);
    final int pageSize = pageSizeOf(rid);
    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    final int committedVersion = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
    pageManager.removePageFromCache(pageId);

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    final int stripe = pageManager.beginVersionPublication(pageId);
    boolean ended = false;
    try {
      final CountDownLatch attempts = new CountDownLatch(PageManager.LOAD_ATTEMPTS);
      final Thread[] readerThread = new Thread[1];
      PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
        if (Thread.currentThread() == readerThread[0] && id.equals(pageId))
          attempts.countDown();
      };
      final Future<Integer> reader = executor.submit(() -> {
        readerThread[0] = Thread.currentThread();
        return pageManager.getMostRecentVersionOfPage(pageId, pageSize);
      });
      assertThat(attempts.await(WAIT_S, TimeUnit.SECONDS)).as("every attempt was refused").isTrue();
      assertThat(pageManager.readCache.get(pageId)).as("no refused image was cached").isNull();
      assertThat(reader.isDone()).as("the reader waits for the stripe").isFalse();

      pageManager.endVersionPublication(stripe);
      ended = true;
      assertThat(reader.get(WAIT_S, TimeUnit.SECONDS)).isEqualTo(committedVersion);
      assertThat(pageManager.readCache.get(pageId)).as("the image read after the quiet look is cached").isNotNull();
    } finally {
      if (!ended)
        pageManager.endVersionPublication(stripe);
      executor.shutdownNow();
    }
  }

  /** An interrupted reader waiting for its stripe fails with a retryable conflict, never with an image that may be superseded. */
  @Test
  void anInterruptedReaderWaitingForTheStripeFailsAsARetryableConflict() throws Exception {
    final RID rid = createRecord();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = pageIdOf(rid);
    final int pageSize = pageSizeOf(rid);
    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    pageManager.removePageFromCache(pageId);

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    final int stripe = pageManager.beginVersionPublication(pageId);
    try {
      final CountDownLatch attempts = new CountDownLatch(PageManager.LOAD_ATTEMPTS);
      final Thread[] readerThread = new Thread[1];
      PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
        if (Thread.currentThread() == readerThread[0] && id.equals(pageId))
          attempts.countDown();
      };
      final Future<Integer> reader = executor.submit(() -> {
        readerThread[0] = Thread.currentThread();
        return pageManager.getMostRecentVersionOfPage(pageId, pageSize);
      });
      assertThat(attempts.await(WAIT_S, TimeUnit.SECONDS)).as("every attempt was refused").isTrue();
      readerThread[0].interrupt();

      assertThatThrownBy(() -> reader.get(WAIT_S, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
          .hasCauseInstanceOf(ConcurrentModificationException.class);
      assertThat(pageManager.readCache.get(pageId)).as("no refused image was cached").isNull();
    } finally {
      pageManager.endVersionPublication(stripe);
      executor.shutdownNow();
    }
  }

  /** {@link PageManager#overwritePage} is a publication too: a reader holding the older file image must not cache it over it. */
  @Test
  void anImageReadBeforeAnOverwriteIsNotCachedOverTheOverwrittenVersion() throws Exception {
    final RID rid = createRecord();
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = pageIdOf(rid);
    final int pageSize = pageSizeOf(rid);
    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    final ImmutablePage current = pageManager.getImmutablePage(pageId, pageSize, false, false);
    final int versionBefore = (int) current.getVersion();
    final byte[] image = Arrays.copyOf(current.getContent().array(), pageSize);
    // the page header carries the version the file read answers
    new Binary(image).putInt(BasePage.PAGE_VERSION_OFFSET, versionBefore + 1);
    final MutablePage newer = new MutablePage(pageId, pageSize, image, versionBefore + 1, current.getContentSize());
    pageManager.removePageFromCache(pageId);

    final Thread reader = Thread.currentThread();
    final AtomicBoolean fired = new AtomicBoolean();
    PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
      if (Thread.currentThread() != reader || !id.equals(pageId) || !fired.compareAndSet(false, true))
        return;
      // the reader holds the file image: the page is overwritten on another thread, and the cache evicts it
      final Thread writer = new Thread(() -> {
        try {
          pageManager.overwritePage(newer);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      });
      writer.start();
      try {
        writer.join(TimeUnit.SECONDS.toMillis(WAIT_S));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      assertThat(writer.isAlive()).as("the overwrite ended").isFalse();
      pageManager.removePageFromCache(pageId);
    };

    final int firstVersion = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
    assertThat(fired.get()).isTrue();
    PageManager.TEST_LOADED_IMAGE_HOOK = null;
    assertThat(firstVersion).as("the reader must not answer with the older image it held").isEqualTo(versionBefore + 1);
    assertThat(pageManager.getMostRecentVersionOfPage(pageId, pageSize)).isEqualTo(versionBefore + 1);
  }

  private RID createRecord() {
    database.transaction(() -> database.getSchema().createDocumentType("StaleImage"));
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("StaleImage").set("v", 1).save().getIdentity());
    return rid[0];
  }

  private PageId pageIdOf(final RID rid) {
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
    return new PageId(database, bucket.getFileId(), 0);
  }

  private int pageSizeOf(final RID rid) {
    return ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getPageSize();
  }
}
