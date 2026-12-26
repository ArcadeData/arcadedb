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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13441: a page committed with asynchronous flush and then rewritten by a commit with synchronous flush (a
 * database whose async flush is turned off after {@code create()}) used to leave the older copy in the flush pipeline,
 * and that copy reached the file AFTER the synchronous write, reverting the page on disk. On the dictionary page that
 * re-registered every property name in another order on the next open, so every record decoded under shifted names.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SyncCommitSupersedesPendingFlushTest {
  private static final List<String> PROPERTIES     = List.of("name", "email", "age", "city", "country");
  private static final String       DATABASE_PATH  = "target/databases/" + SyncCommitSupersedesPendingFlushTest.class.getSimpleName();
  private static final String       BLOCKER_PATH   = DATABASE_PATH + "-blocker";

  // Holds the flush thread until the test releases it, whatever fails: every test's finally counts it down
  private final CountDownLatch release = new CountDownLatch(1);

  @AfterEach
  void tearDown() {
    release.countDown();
    PageManager.setPageWriteFaultInjector(null);
    for (final String path : new String[] { DATABASE_PATH, BLOCKER_PATH }) {
      final DatabaseFactory factory = new DatabaseFactory(path);
      if (factory.exists())
        factory.open().drop();
      FileUtils.deleteRecursively(new File(path));
    }
  }

  /**
   * The older copy is still QUEUED when the synchronous write happens: the flush thread is held on a batch of another
   * database, so the batch of {@code create()} waits behind it.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aQueuedCopyOfTheDictionaryPageDoesNotRevertTheSynchronousWrite() throws Exception {
    final Database blocker = new DatabaseFactory(BLOCKER_PATH).create();
    try {
      final CountDownLatch held = new CountDownLatch(1);
      final String blockerName = blocker.getName();
      PageManager.setPageWriteFaultInjector(pageId -> {
        if (isFlushThread() && blockerName.equals(pageId.getDatabase().getName())) {
          held.countDown();
          awaitQuietly(release, 3_600);
        }
      });

      blocker.transaction(() -> blocker.getSchema().createDocumentType("Blocker"));
      assertThat(held.await(30, TimeUnit.SECONDS)).as("the flush thread must be held on the blocker's batch").isTrue();

      try {
        final Map<String, Integer> before;
        try (final Database db = new DatabaseFactory(DATABASE_PATH).create()) {
          try {
            before = declareSchemaSynchronously(db);
            // The queued copy of create() is written now, after the synchronous rewrites of the dictionary page
          } finally {
            // Before the close, which waits for the held flush thread
            release.countDown();
          }
        }
        assertSurvivesReopen(before);
      } finally {
        release.countDown();
      }
    } finally {
      // Before the drop, which waits for the held flush thread: also when the setup failed
      release.countDown();
      PageManager.setPageWriteFaultInjector(null);
      blocker.drop();
    }
  }

  /**
   * The older copy is IN FLIGHT when the synchronous write starts: the flush thread is inside the write of dictionary
   * page 0 of {@code create()}, held there for a while. It must not land after the synchronous write.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void anInFlightCopyOfTheDictionaryPageDoesNotRevertTheSynchronousWrite() throws Exception {
    final CountDownLatch held = new CountDownLatch(1);
    PageManager.setPageWriteFaultInjector(pageId -> {
      if (isFlushThread() && pageId.getFileId() == 0 && pageId.getPageNumber() == 0 && DATABASE_PATH.endsWith(
          pageId.getDatabase().getName())) {
        held.countDown();
        awaitQuietly(release, 3_600);
      }
    });

    final Thread releaser = new Thread(() -> {
      // Released by time, not by the test thread. With the fix the synchronous writes land while this one is held,
      // and the held write, released afterwards, finds a newer version recorded and is skipped. The 500 ms only widen
      // the window in which the synchronous writes race the held one; the assertions hold either way
      awaitQuietly(held, 30);
      try {
        Thread.sleep(500);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      release.countDown();
    });
    releaser.start();
    try {
      final Map<String, Integer> before;
      try (final Database db = new DatabaseFactory(DATABASE_PATH).create()) {
        try {
          // Before the synchronous writes: they take a copy that is only queued out of the pipeline, and then nothing is in flight
          assertThat(held.await(30, TimeUnit.SECONDS)).as("the flush thread must be held on dictionary page 0").isTrue();
          before = declareSchemaSynchronously(db);
        } finally {
          // Before the close, which waits for the held flush thread
          release.countDown();
        }
      }
      assertSurvivesReopen(before);
    } finally {
      release.countDown();
      releaser.join();
    }
  }

  /**
   * The page written synchronously can be the very instance still queued for its asynchronous write: a compaction
   * writes each data page asynchronously when it fills, then writes the same pages again synchronously with the root of
   * the series. That instance is not a superseded copy: taken out of the pipeline as one, and marked, it was skipped by
   * the synchronous write too, and the page never reached the file.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void theSameInstanceQueuedAsynchronouslyAndThenWrittenSynchronouslyReachesTheFile() throws Exception {
    final Database blocker = new DatabaseFactory(BLOCKER_PATH).create();
    try {
      final CountDownLatch held = new CountDownLatch(1);
      final String blockerName = blocker.getName();
      PageManager.setPageWriteFaultInjector(pageId -> {
        if (isFlushThread() && blockerName.equals(pageId.getDatabase().getName())) {
          held.countDown();
          awaitQuietly(release, 3_600);
        }
      });

      blocker.transaction(() -> blocker.getSchema().createDocumentType("Blocker"));
      assertThat(held.await(30, TimeUnit.SECONDS)).as("the flush thread must be held on the blocker's batch").isTrue();

      final PageId pageId;
      final int pageSize;
      final int markerOffset;
      try (final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(DATABASE_PATH).create()) {
        try {
          final PaginatedComponent bucket = (PaginatedComponent) db.getSchema().createDocumentType("Item").getBuckets(false)
              .getFirst();
          pageSize = bucket.getPageSize();
          pageId = new PageId(db, bucket.getFileId(), bucket.getTotalPages());

          final MutablePage page = new MutablePage(pageId, pageSize);
          markerOffset = page.getMaxContentSize() - Integer.BYTES;
          page.writeInt(markerOffset, 13441);

          final PageManager pageManager = db.getPageManager();
          pageManager.updatePageVersion(page, true);
          // Queued behind the held batch of the blocker, then the same instance is written synchronously
          pageManager.writePages(List.of(page), true);
          pageManager.writePages(List.of(page), false);

          // The instance was the only copy the detach reached, but an older one could still sit in a batch the flush
          // thread polled and had not published: the write is recorded all the same
          assertThat(pageManager.getFlushThread().isOlderThanASyncWrite(new MutablePage(pageId, pageSize)))
              .as("a copy older than the synchronous write must be skipped").isTrue();

        } finally {
          // Before the close, which waits for the held flush thread
          release.countDown();
        }
      } finally {
        release.countDown();
      }

      PageManager.setPageWriteFaultInjector(null);
      try (final Database db = new DatabaseFactory(DATABASE_PATH).open()) {
        final PageId reopened = new PageId(db, pageId.getFileId(), pageId.getPageNumber());
        final ImmutablePage page = ((DatabaseInternal) db).getPageManager().getImmutablePage(reopened, pageSize, false, false);
        assertThat(page).as("the page must have reached the file").isNotNull();
        assertThat(page.readInt(markerOffset)).as("the page on disk must hold the content written").isEqualTo(13441);
      }
    } finally {
      // Before the drop, which waits for the held flush thread: also when the setup failed
      release.countDown();
      PageManager.setPageWriteFaultInjector(null);
      blocker.drop();
    }
  }

  /**
   * A pending batch keeps the very ArrayList its caller passed. Passed again to a synchronous write, that list was
   * changed under the write's loop by the detach, which removes the pages from the pending batches: the loop stopped
   * after the first page, and the second one was never written synchronously.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void theSameListQueuedAsynchronouslyAndThenWrittenSynchronouslyWritesEveryPage() throws Exception {
    final Database blocker = new DatabaseFactory(BLOCKER_PATH).create();
    try {
      final CountDownLatch held = new CountDownLatch(1);
      final String blockerName = blocker.getName();
      PageManager.setPageWriteFaultInjector(pageId -> {
        if (isFlushThread() && blockerName.equals(pageId.getDatabase().getName())) {
          held.countDown();
          awaitQuietly(release, 3_600);
        }
      });

      blocker.transaction(() -> blocker.getSchema().createDocumentType("Blocker"));
      assertThat(held.await(30, TimeUnit.SECONDS)).as("the flush thread must be held on the blocker's batch").isTrue();

      try (final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(DATABASE_PATH).create()) {
        try {
          final PaginatedComponent bucket = (PaginatedComponent) db.getSchema().createDocumentType("Item").getBuckets(false)
              .getFirst();
          final int pageSize = bucket.getPageSize();
          final PageManager pageManager = db.getPageManager();

          final List<MutablePage> pages = new ArrayList<>();
          for (int i = 0; i < 2; i++) {
            final MutablePage page = new MutablePage(new PageId(db, bucket.getFileId(), bucket.getTotalPages() + i), pageSize);
            page.writeInt(page.getMaxContentSize() - Integer.BYTES, 13441 + i);
            pageManager.updatePageVersion(page, true);
            pages.add(page);
          }

          // The pipeline changes the shared list: keep the pages apart to check them
          final List<MutablePage> created = List.copyOf(pages);

          // Queued behind the held batch of the blocker, then the same list is written synchronously
          pageManager.writePages(pages, true);
          pageManager.writePages(pages, false);

          assertThat(created).hasSize(2);
          for (final MutablePage page : created)
            assertThat(pageManager.getFlushThread().pageIndex.get(page.getPageId()))
                .as("page %s must have been written synchronously, not left pending", page.getPageId()).isNull();
        } finally {
          // Before the close, which waits for the held flush thread
          release.countDown();
        }
      } finally {
        release.countDown();
      }
    } finally {
      // Before the drop, which waits for the held flush thread: also when the setup failed
      release.countDown();
      PageManager.setPageWriteFaultInjector(null);
      blocker.drop();
    }
  }

  /**
   * A synchronous write that fails takes nothing out of the pipeline: the copies leave it only once the newer image is
   * on disk, so the pending copy is still the one reads resolve and the one the flush thread writes.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aFailedSynchronousWriteLeavesThePendingCopyInThePipeline() throws Exception {
    final Database blocker = new DatabaseFactory(BLOCKER_PATH).create();
    final PageId pageId;
    final int pageSize;
    final int markerOffset;
    try {
      final CountDownLatch held = new CountDownLatch(1);
      final AtomicReference<PageId> failWritesOf = new AtomicReference<>();
      final String blockerName = blocker.getName();
      PageManager.setPageWriteFaultInjector(id -> {
        if (isFlushThread() && blockerName.equals(id.getDatabase().getName())) {
          held.countDown();
          awaitQuietly(release, 3_600);
        } else if (!isFlushThread() && id.equals(failWritesOf.get()))
          throw new IOException("injected failure of the synchronous write");
      });
      blocker.transaction(() -> blocker.getSchema().createDocumentType("Blocker"));
      assertThat(held.await(30, TimeUnit.SECONDS)).as("the flush thread must be held on the blocker's batch").isTrue();

      try (final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(DATABASE_PATH).create()) {
        try {
          final PaginatedComponent bucket = (PaginatedComponent) db.getSchema().createDocumentType("Item").getBuckets(false)
              .getFirst();
          pageSize = bucket.getPageSize();
          pageId = new PageId(db, bucket.getFileId(), bucket.getTotalPages());
          final PageManager pageManager = db.getPageManager();

          final MutablePage older = new MutablePage(pageId, pageSize);
          markerOffset = older.getMaxContentSize() - Integer.BYTES;
          older.writeInt(markerOffset, 1);
          pageManager.updatePageVersion(older, true);
          // Queued behind the held batch of the blocker
          pageManager.writePages(List.of(older), true);

          final MutablePage newer = pageManager.getImmutablePage(pageId, pageSize, false, false).modify();
          newer.writeInt(markerOffset, 2);
          pageManager.updatePageVersion(newer, false);

          failWritesOf.set(pageId);
          assertThatThrownBy(() -> pageManager.writePages(List.of(newer), false)).isInstanceOf(IOException.class);
          failWritesOf.set(null);

          assertThat(pageManager.getFlushThread().pageIndex.get(pageId)).as("the pending copy must still be in the pipeline")
              .isSameAs(older);
          assertThat(older.isSupersededOnDisk()).isFalse();
          assertThat(pageManager.getFlushThread().isOlderThanASyncWrite(older)).isFalse();
        } finally {
          // Before the close, which waits for the held flush thread
          release.countDown();
        }
      } finally {
        release.countDown();
      }
    } finally {
      // Before the drop, which waits for the held flush thread: also when the setup failed
      release.countDown();
      PageManager.setPageWriteFaultInjector(null);
      blocker.drop();
    }

    try (final Database db = new DatabaseFactory(DATABASE_PATH).open()) {
      final PageId reopened = new PageId(db, pageId.getFileId(), pageId.getPageNumber());
      final ImmutablePage page = ((DatabaseInternal) db).getPageManager().getImmutablePage(reopened, pageSize, false, false);
      assertThat(page.readInt(markerOffset)).as("the pending copy must have reached the file").isEqualTo(1);
    }
  }

  /**
   * A copy the flush thread polled but had not yet published as in flight is out of reach of the detach, so the
   * synchronous write records its version under the page's I/O lock, and the flush thread skips any OLDER copy it
   * writes after that. Driven directly, since the poll-to-publication window is a few instructions wide.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aCopyOlderThanARecordedSynchronousWriteIsNeverWrittenAfterIt() throws Exception {
    final PageId pageId;
    final int pageSize;
    final int markerOffset;
    // The flush thread is held inside one flush cycle for the whole test: an entry lives until the cycle it was
    // recorded in ends, and an idle thread would end one every second
    final Database blocker = new DatabaseFactory(BLOCKER_PATH).create();
    try {
      final CountDownLatch held = new CountDownLatch(1);
      final String blockerName = blocker.getName();
      PageManager.setPageWriteFaultInjector(id -> {
        if (isFlushThread() && blockerName.equals(id.getDatabase().getName())) {
          held.countDown();
          awaitQuietly(release, 3_600);
        }
      });
      blocker.transaction(() -> blocker.getSchema().createDocumentType("Blocker"));
      assertThat(held.await(30, TimeUnit.SECONDS)).as("the flush thread must be held on the blocker's batch").isTrue();

      try (final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(DATABASE_PATH).create()) {
        try {
          db.setAsyncFlush(false);
          final PaginatedComponent bucket = (PaginatedComponent) db.getSchema().createDocumentType("Item").getBuckets(false)
              .getFirst();
          pageSize = bucket.getPageSize();
          pageId = new PageId(db, bucket.getFileId(), bucket.getTotalPages());
          final PageManager pageManager = db.getPageManager();

          final MutablePage older = new MutablePage(pageId, pageSize);
          markerOffset = older.getMaxContentSize() - Integer.BYTES;
          older.writeInt(markerOffset, 1);
          pageManager.updatePageVersion(older, true);
          pageManager.writePages(List.of(older), false);

          final MutablePage newer = pageManager.getImmutablePage(pageId, pageSize, false, false).modify();
          newer.writeInt(markerOffset, 2);
          pageManager.updatePageVersion(newer, false);
          assertThat(newer.getVersion()).isGreaterThan(older.getVersion());

          // The synchronous write of the newer image, as recorded when it found the page pending
          assertThat(pageManager.flushPage(newer)).isTrue();
          pageManager.getFlushThread().recordSyncWrite(newer);

          // The older copy reaches the flush thread only now: it must not land over the newer image
          assertThat(pageManager.flushPage(older)).as("the older copy must be skipped").isFalse();
          assertThat(older.isSupersededOnDisk()).isTrue();
        } finally {
          // Before the close, which waits for the held flush thread
          release.countDown();
        }
      } finally {
        release.countDown();
      }
    } finally {
      // Before the drop, which waits for the held flush thread: also when the setup failed
      release.countDown();
      PageManager.setPageWriteFaultInjector(null);
      blocker.drop();
    }

    try (final Database db = new DatabaseFactory(DATABASE_PATH).open()) {
      final PageId reopened = new PageId(db, pageId.getFileId(), pageId.getPageNumber());
      final ImmutablePage page = ((DatabaseInternal) db).getPageManager().getImmutablePage(reopened, pageSize, false, false);
      assertThat(page.readInt(markerOffset)).as("the file must hold the newer image").isEqualTo(2);
    }
  }

  /**
   * An older copy whose write failed while a synchronous write put a newer image on disk is not kept for a retry: the
   * retry would land after that image, cycles later, when the recorded version may be gone.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aFailedOlderCopyIsNotKeptForARetryOverASynchronousWrite() throws Exception {
    try (final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(DATABASE_PATH).create()) {
      final PaginatedComponent bucket = (PaginatedComponent) db.getSchema().createDocumentType("Item").getBuckets(false)
          .getFirst();
      final int pageSize = bucket.getPageSize();
      final PageId pageId = new PageId(db, bucket.getFileId(), bucket.getTotalPages());
      final PageManager pageManager = db.getPageManager();
      final PageManagerFlushThread flushThread = pageManager.getFlushThread();

      final MutablePage older = new MutablePage(pageId, pageSize);
      pageManager.updatePageVersion(older, true);
      pageManager.writePages(List.of(older), false);
      final MutablePage newer = pageManager.getImmutablePage(pageId, pageSize, false, false).modify();
      pageManager.updatePageVersion(newer, false);

      // Recorded as the synchronous write does it, right after the write and before its detach (pinned)
      flushThread.recordSyncWrite(newer);
      flushThread.registerFailedFlush(older);

      assertThat(flushThread.hasPendingCopy(pageId)).as("the failed older copy must not be kept for a retry").isFalse();
      assertThat(older.isSupersededOnDisk()).isTrue();

      // A failed copy that no synchronous write superseded is kept, as before
      final MutablePage other = new MutablePage(new PageId(db, bucket.getFileId(), bucket.getTotalPages() + 1), pageSize);
      flushThread.registerFailedFlush(other);
      assertThat(flushThread.hasPendingCopy(other.getPageId())).isTrue();
      assertThat(other.isSupersededOnDisk()).isFalse();
    }
  }

  // Regression: #16081
  /**
   * The flush thread holds the page in the batch it is writing, out of reach of the detach, when the same instance is
   * written synchronously and the file is forced (a compaction does that before it publishes its files). Written again by
   * the flush thread, the page left the file modified after the fsync that was to make it durable.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void theSameInstanceInFlightIsNotWrittenAgainAfterTheSynchronousWrite() throws Exception {
    try (final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(DATABASE_PATH).create()) {
      try {
        final PageManager pageManager = db.getPageManager();
        final PaginatedComponent bucket = (PaginatedComponent) db.getSchema().createDocumentType("Item").getBuckets(false)
            .getFirst();
        final PaginatedComponent other = (PaginatedComponent) db.getSchema().createDocumentType("Other").getBuckets(false)
            .getFirst();
        assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();

        final PageId pageId = new PageId(db, bucket.getFileId(), bucket.getTotalPages());
        final CountDownLatch held = new CountDownLatch(1);
        PageManager.setPageWriteFaultInjector(id -> {
          if (isFlushThread() && pageId.equals(id)) {
            held.countDown();
            awaitQuietly(release, 3_600);
          }
        });

        final MutablePage page = new MutablePage(pageId, bucket.getPageSize());
        final int markerOffset = page.getMaxContentSize() - Integer.BYTES;
        page.writeInt(markerOffset, 1);
        pageManager.updatePageVersion(page, true);
        // The last page of the batch tells when the flush thread is past the first one
        final MutablePage last = new MutablePage(new PageId(db, other.getFileId(), other.getTotalPages()), other.getPageSize());
        pageManager.updatePageVersion(last, true);
        pageManager.writePages(List.of(page, last), true);
        assertThat(held.await(30, TimeUnit.SECONDS)).as("the flush thread must be held on the page").isTrue();

        // Still filled after it was queued, as a compaction does
        page.writeInt(markerOffset, 2);
        pageManager.writePages(List.of(page), false);

        final PaginatedComponentFile file = (PaginatedComponentFile) db.getFileManager().getFile(bucket.getFileId());
        assertThat(db.getFileManager().syncFile(bucket.getFileId())).isTrue();
        assertThat(file.isModifiedSinceLastSync()).isFalse();

        release.countDown();
        assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();
        assertThat(pageManager.getPendingVersionOfPage(last.getPageId())).as("the flush thread is past the page").isEqualTo(-1);

        assertThat(file.isModifiedSinceLastSync()).as("the flush thread must not write the page again after the fsync").isFalse();
        assertThat(markerInTheFile(file, pageId, markerOffset)).isEqualTo(2);

        // Changed and published again, the same instance is written again: synchronously, then asynchronously
        page.writeInt(markerOffset, 3);
        pageManager.writePages(List.of(page), false);
        assertThat(markerInTheFile(file, pageId, markerOffset)).as("second synchronous write").isEqualTo(3);

        // Marked by hand from here on: the writes above found no pending copy, so they left no mark to clear
        page.markWrittenSynchronously();
        page.writeInt(markerOffset, 4);
        pageManager.writePages(List.of(page), true);
        assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();
        assertThat(markerInTheFile(file, pageId, markerOffset)).as("asynchronous write after it").isEqualTo(4);

        page.markWrittenSynchronously();
        page.writeInt(markerOffset, 5);
        pageManager.overwritePage(page);
        assertThat(markerInTheFile(file, pageId, markerOffset)).as("overwrite after it").isEqualTo(5);
      } finally {
        // Before the close, which waits for the held flush thread
        release.countDown();
      }
    }
  }

  private static int markerInTheFile(final PaginatedComponentFile file, final PageId pageId, final int markerOffset)
      throws IOException {
    final CachedPage read = new CachedPage(PageManager.INSTANCE, pageId, file.getPageSize());
    file.read(read);
    return read.useAsImmutable().readInt(markerOffset);
  }

  /** The application's sequence of the issue: async flush turned off right after {@code create()}, then the schema. */
  private static Map<String, Integer> declareSchemaSynchronously(final Database db) {
    db.setAsyncFlush(false);
    final VertexType type = db.getSchema().createVertexType("Item");
    for (final String p : PROPERTIES)
      type.createProperty(p, Type.STRING);
    db.transaction(() -> {
      for (int v = 0; v < 3; v++) {
        final MutableVertex vertex = db.newVertex("Item");
        for (final String p : PROPERTIES)
          vertex.set(p, p + "-" + v);
        vertex.save();
      }
    });
    return new TreeMap<>(dictionary(db));
  }

  private void assertSurvivesReopen(final Map<String, Integer> before) {
    PageManager.setPageWriteFaultInjector(null);
    try (final Database db = new DatabaseFactory(DATABASE_PATH).open()) {
      assertThat(new TreeMap<>(dictionary(db))).as("the dictionary must be the one written before close").isEqualTo(before);
      final Vertex first = db.iterateType("Item", false).next().asVertex();
      for (final String p : PROPERTIES)
        assertThat(first.getString(p)).as("property '%s' must decode under its own name", p).startsWith(p + "-");
    }
  }

  private static Map<String, Integer> dictionary(final Database db) {
    return ((DatabaseInternal) db).getSchema().getEmbedded().getDictionary().getDictionaryMap();
  }

  private static boolean isFlushThread() {
    return Thread.currentThread() instanceof PageManagerFlushThread;
  }

  private static void awaitQuietly(final CountDownLatch latch, final int seconds) {
    try {
      latch.await(seconds, TimeUnit.SECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
