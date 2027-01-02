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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarIndex;
import com.arcadedb.log.WarningCapture;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.utility.ShortTransferFileChannel;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A full schema reload of a LIVE database builds a new component on every file, and a component built from a file counts its
 * pages from the file's size, which lags a commit until the flush thread writes the page. The mutable file of an LSM index created
 * just before the reload has its header page committed and still queued for flushing: the new instance counted no page, took the
 * file for the header-less leftover of a compaction (issue #10046), and the reload left that bucket's index out of the schema. That
 * is issue #12101, the flaky {@code ColumnarIndexManagerLifecycleTest.registerIsIdempotentPerIndexFileId}: a COLUMNAR index keeps
 * its schema face in such an LSM file, so it lost the sub-index of a bucket, or the whole index when no page had reached the disk.
 * <p>
 * Made deterministic by suspending the page flush across the index creation and the reload, so every page the creation commits
 * stays off the disk, as {@link SchemaReloadDictionaryPagesNotFlushedTest} does for the dictionary.
 */
class SchemaReloadIndexPagesNotFlushedTest extends TestHelper {

  @Test
  void aReloadKeepsTheLsmIndexWhoseHeaderPagesTheFlushHasNotWrittenYet() throws IOException {
    assertTheReloadKeepsEveryBucketIndex("NOTUNIQUE");
  }

  @Test
  void aReloadKeepsTheColumnarIndexWhoseHeaderPagesTheFlushHasNotWrittenYet() throws IOException {
    assertTheReloadKeepsEveryBucketIndex("COLUMNAR");
  }

  /**
   * The probe follows the pipeline page after page, not only up to the header: a component built while several of its pages are
   * committed and not written counts all of them. Checked on a component built through its load constructor, outside of any
   * schema publication, whose carry-over would otherwise raise the count anyway.
   */
  @Test
  void aComponentBuiltOnTheFileCountsEveryCommittedPageTheFlushHasNotWrittenYet() throws IOException {
    reopenDatabase();
    final DatabaseInternal db = (DatabaseInternal) database;
    final Dictionary live = db.getSchema().getEmbedded().getDictionary();
    final int pagesOnDisk = live.getCommittedPageCount();

    assertThat(PageManager.INSTANCE.getFlushThread().setSuspended(database, true))
        .as("flush suspension must engage or the new pages could reach disk, invalidating the test").isTrue();
    try {
      // names far bigger than the room a page leaves, so every few of them roll the dictionary onto a new page
      int i = 0;
      while (live.getCommittedPageCount() < pagesOnDisk + 3)
        live.getIdByName("manyPendingPages_%06d_".formatted(i++) + "x".repeat(20_000), true);
      assertThat(live.getComponentFile().getSize()).as("the premise: none of the new pages is on disk")
          .isEqualTo((long) pagesOnDisk * live.getPageSize());
      assertThat(PageManager.INSTANCE.getPendingVersionOfPage(new PageId(db, live.getFileId(), live.getCommittedPageCount() - 1)))
          .as("the premise: the last page is held by the flush pipeline").isNotNegative();

      final Dictionary built = new Dictionary(db, live.getName(), live.getComponentFile().getFilePath(), live.getFileId(),
          ComponentFile.MODE.READ_WRITE, live.getPageSize(), live.getVersion());

      assertThat(built).as("a new instance, built on the file of the live one").isNotSameAs(live);
      assertThat(built.getCommittedPageCount()).as("every committed page is counted, the pending ones included")
          .isEqualTo(live.getCommittedPageCount());
      assertThat(built.getDictionaryMap()).as("and read: no committed name is lost").isEqualTo(live.getDictionaryMap());
    } finally {
      PageManager.INSTANCE.getFlushThread().setSuspended(database, false);
    }
  }

  /**
   * A component built on the file while the flush thread is in the middle of appending a page does not take the written part of that
   * page for the torn tail of a killed process (issue #16357): the build waits for the append, and logs no warning.
   */
  @Test
  void aComponentBuiltWhileAPageIsBeingAppendedDoesNotReportATornTail() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final Dictionary live = db.getSchema().getEmbedded().getDictionary();
    final PaginatedComponentFile file = live.getComponentFile();
    assertThat(PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();

    final Field channelField = PaginatedComponentFile.class.getDeclaredField("channel");
    channelField.setAccessible(true);
    final FileChannel channel = (FileChannel) channelField.get(file);
    final Field lockField = PaginatedComponentFile.class.getDeclaredField("extendLock");
    lockField.setAccessible(true);
    final ReentrantLock extendLock = (ReentrantLock) lockField.get(file);

    final CountDownLatch halfWritten = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    channelField.set(file, new ShortTransferFileChannel(channel, 4096) {
      @Override
      public int write(final ByteBuffer src, final long position) throws IOException {
        final int written = super.write(src, position);
        if (src.hasRemaining() && size() % file.getPageSize() != 0) {
          halfWritten.countDown();
          try {
            goOn.await();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        return written;
      }
    });

    final AtomicReference<Dictionary> built = new AtomicReference<>();
    final AtomicReference<List<String>> warnings = new AtomicReference<>();
    final Thread builder = new Thread(() -> warnings.set(WarningCapture.captureWarnings(() -> {
      try {
        built.set(new Dictionary(db, live.getName(), file.getFilePath(), live.getFileId(), ComponentFile.MODE.READ_WRITE,
            live.getPageSize(), live.getVersion()));
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    })));
    try {
      // names far bigger than the room a page leaves, so they roll the dictionary onto a new page
      final int pagesOnDisk = live.getCommittedPageCount();
      for (int i = 0; live.getCommittedPageCount() == pagesOnDisk; i++)
        live.getIdByName("pageBeingAppended_%06d_".formatted(i) + "x".repeat(20_000), true);
      assertThat(halfWritten.await(30, TimeUnit.SECONDS)).as("the premise: a page is being appended").isTrue();
      assertThat(file.getSize() % file.getPageSize()).as("the premise: the file ends with a part of it").isNotZero();

      builder.start();
      // it is built, or it waits for the append (the deadline is for a build that waits for anything else)
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (builder.isAlive() && !extendLock.hasQueuedThread(builder) && System.nanoTime() < deadline)
        Thread.onSpinWait();
    } finally {
      goOn.countDown();
      builder.join(30_000);
      PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(db);
      channelField.set(file, channel);
    }

    assertThat(built.get()).isNotNull();
    assertThat(warnings.get()).noneMatch(w -> w.contains("not a multiple of its page size"));
    assertThat(built.get().getCommittedPageCount()).isEqualTo(live.getCommittedPageCount());
    assertThat(built.get().getDictionaryMap()).isEqualTo(live.getDictionaryMap());
  }

  private void assertTheReloadKeepsEveryBucketIndex(final String indexType) throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE Asset BUCKETS 2");
    database.command("sql", "CREATE PROPERTY Asset.brand STRING");
    final DatabaseInternal db = (DatabaseInternal) database;
    // everything created so far reaches the disk, so only the index creation below has pages the flush holds back
    assertThat(db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db)).isTrue();

    final LocalSchema schema = db.getSchema().getEmbedded();
    assertThat(PageManager.INSTANCE.getFlushThread().setSuspended(database, true))
        .as("flush suspension must engage or the new pages could reach disk, invalidating the test").isTrue();
    try {
      database.command("sql", "CREATE INDEX ON Asset (brand) " + indexType);
      final String indexName = database.getSchema().getType("Asset").getIndexesByProperties("brand").getFirst().getName();
      final List<IndexInternal> before = typeIndex(indexName).getSubIndexes();
      assertThat(before).hasSize(2);
      for (final IndexInternal sub : before) {
        final PaginatedComponent file = (PaginatedComponent) schema.getFileById(sub.getFileId());
        assertThat(file.getCommittedPageCount()).as("the premise: the header page of '%s' is committed", file.getName()).isPositive();
        assertThat(file.getComponentFile().getSize()).as("the premise: the header page of '%s' is not on disk", file.getName())
            .isZero();
      }

      schema.load(ComponentFile.MODE.READ_WRITE, true);

      final List<IndexInternal> after = typeIndex(indexName).getSubIndexes();
      assertThat(after).as("the reload keeps the index of every bucket").hasSize(2);
      for (int i = 0; i < after.size(); i++) {
        assertThat(after.get(i)).as("the reload built a new instance").isNotSameAs(before.get(i));
        assertThat(after.get(i).getAssociatedBucketId()).isEqualTo(before.get(i).getAssociatedBucketId());
        final PaginatedComponent file = (PaginatedComponent) schema.getFileById(after.get(i).getFileId());
        assertThat(file.getCommittedPageCount()).as("the reloaded '%s' counts its committed header page", file.getName())
            .isPositive();
        if (after.get(i) instanceof ColumnarIndex columnar)
          assertThat(columnar.isUsable()).isTrue();
      }
      assertThat(typeIndex(indexName).isValid()).isTrue();
    } finally {
      PageManager.INSTANCE.getFlushThread().setSuspended(database, false);
    }

    // the records written after the reload reach the reloaded index, as the integrity check of the teardown verifies
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newDocument("Asset").set("brand", "b" + i).save();
    });
  }

  private TypeIndex typeIndex(final String name) {
    final Index index = database.getSchema().getIndexByName(name);
    assertThat(index).isInstanceOf(TypeIndex.class);
    return (TypeIndex) index;
  }
}
