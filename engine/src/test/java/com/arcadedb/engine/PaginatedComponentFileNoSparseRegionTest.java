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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Issue #14427: a page written past the end of its file (the page after one a rolled-back transaction reserved and never
 * wrote, or a page the flush writes before a lower one) left a never-written, sparse region in the file, which some
 * storage reads back wrong, the real pages next to it included. The file layer now writes zeros in front of such a page,
 * so no region of a page file is ever left unwritten, and the zeros never land on a page another thread wrote.
 * <p>
 * Whether a region was written cannot be told from Java (a hole reads as zeros too), so the tests that pin the absence of
 * a hole ask the file system how many bytes the file occupies, and are skipped where the file system does not keep holes
 * (APFS, Windows) or folds written zeros back into holes (a compressing file system). The Linux CI runners keep them.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PaginatedComponentFileNoSparseRegionTest {

  private static final int PAGE_SIZE       = 64 * 1024;
  private static final int SMALL_PAGE_SIZE = 4 * 1024;
  private static final int FILE_ID         = 1;

  @Nested
  class FileLevel extends TestHelper {

    @TempDir
    Path tempDir;

    @Test
    void aPageWrittenPastTheEndLeavesNoNeverWrittenRegion() throws Exception {
      assumeHolesAreObservable(tempDir.toFile());

      final PaginatedComponentFile file = open("gap", PAGE_SIZE);
      try {
        file.write(page(0, PAGE_SIZE, (byte) 1));
        file.write(page(32, PAGE_SIZE, (byte) 2));

        assertThat(file.getTotalPages()).isEqualTo(33);
        assertThat(file.getTotalPagesFromChannel()).isEqualTo(33);
        for (int i = 1; i < 32; i++)
          assertThat(read(file, i, PAGE_SIZE)).as("page %d of the gap", i).isEqualTo(filled(PAGE_SIZE, (byte) 0));
        assertThat(read(file, 32, PAGE_SIZE)).isEqualTo(filled(PAGE_SIZE, (byte) 2));
      } finally {
        file.close();
      }

      final File osFile = tempDir.resolve(fileName("gap", PAGE_SIZE)).toFile();
      assertThat(osFile.length()).isEqualTo(33L * PAGE_SIZE);
      assertThat(allocatedBytes(osFile)).as("bytes the file occupies: a smaller number means a never-written region")
          .isGreaterThanOrEqualTo(osFile.length());
    }

    @Test
    void aTornTailIsOverwrittenByTheGap() throws Exception {
      final File osFile = tempDir.resolve(fileName("torn", PAGE_SIZE)).toFile();
      try (final RandomAccessFile raw = new RandomAccessFile(osFile, "rw")) {
        final byte[] tail = new byte[100];
        Arrays.fill(tail, (byte) 7);
        raw.write(tail);
      }

      final PaginatedComponentFile file = open("torn", PAGE_SIZE);
      try {
        assertThat(file.getTotalPages()).isZero();
        file.write(page(2, PAGE_SIZE, (byte) 3));

        assertThat(file.getTotalPages()).isEqualTo(3);
        assertThat(read(file, 0, PAGE_SIZE)).as("the torn tail is part of the gap").isEqualTo(filled(PAGE_SIZE, (byte) 0));
        assertThat(read(file, 1, PAGE_SIZE)).isEqualTo(filled(PAGE_SIZE, (byte) 0));
        assertThat(read(file, 2, PAGE_SIZE)).isEqualTo(filled(PAGE_SIZE, (byte) 3));
      } finally {
        file.close();
      }
      assertThat(osFile.length()).isEqualTo(3L * PAGE_SIZE);
    }

    /**
     * The zeros must never land on a page another thread wrote: every page is written once, in a shuffled order, by
     * several threads at once, so most writes land past the end of the file while other threads write the pages below.
     */
    @Test
    void concurrentOutOfOrderWritesNeverLoseAPage() throws Exception {
      final int pages = 512;
      final int threads = 8;
      for (int round = 0; round < 10; round++) {
        final PaginatedComponentFile file = open("concurrent" + round, SMALL_PAGE_SIZE);
        try {
          final List<Integer> order = new ArrayList<>(pages);
          for (int i = 0; i < pages; i++)
            order.add(i);
          Collections.shuffle(order, new Random(round));

          final CountDownLatch start = new CountDownLatch(1);
          final AtomicReference<Throwable> failure = new AtomicReference<>();
          final List<Thread> writers = new ArrayList<>(threads);
          for (int t = 0; t < threads; t++) {
            final int first = t;
            final Thread writer = new Thread(() -> {
              try {
                assertThat(start.await(30, TimeUnit.SECONDS)).isTrue();
                for (int i = first; i < pages; i += threads) {
                  final int pageNumber = order.get(i);
                  file.write(page(pageNumber, SMALL_PAGE_SIZE, patternOf(pageNumber)));
                }
              } catch (final Throwable e) {
                failure.compareAndSet(null, e);
              }
            }, "issue14427-writer-" + t);
            writers.add(writer);
            writer.start();
          }
          start.countDown();
          for (final Thread writer : writers) {
            writer.join(60_000);
            assertThat(writer.isAlive()).as("a writer hung").isFalse();
          }
          assertThat(failure.get()).isNull();

          assertThat(file.getTotalPages()).isEqualTo(pages);
          for (int i = 0; i < pages; i++)
            assertThat(read(file, i, SMALL_PAGE_SIZE)).as("page %d of round %d", i, round).isEqualTo(filled(SMALL_PAGE_SIZE, patternOf(i)));
        } finally {
          file.close();
        }
      }
    }

    private PaginatedComponentFile open(final String name, final int pageSize) throws IOException {
      return new PaginatedComponentFile(tempDir.resolve(fileName(name, pageSize)).toString(), ComponentFile.MODE.READ_WRITE);
    }

    private String fileName(final String name, final int pageSize) {
      return name + "." + FILE_ID + "." + pageSize + ".v0.bucket";
    }

    private MutablePage page(final int pageNumber, final int pageSize, final byte fill) {
      return new MutablePage(new PageId(database, FILE_ID, pageNumber), pageSize, filled(pageSize, fill), 1, pageSize);
    }

    private byte[] filled(final int size, final byte fill) {
      final byte[] content = new byte[size];
      Arrays.fill(content, fill);
      return content;
    }

    private byte patternOf(final int pageNumber) {
      // NEVER 0, SO A PAGE OVERWRITTEN WITH THE ZEROS OF A GAP CANNOT PASS FOR ITS OWN CONTENT
      return (byte) (1 + pageNumber % 255);
    }

    private byte[] read(final PaginatedComponentFile file, final int pageNumber, final int pageSize) throws IOException {
      final ByteBuffer buffer = ByteBuffer.allocate(pageSize);
      file.readPage(pageNumber, buffer);
      return buffer.array();
    }
  }

  @Nested
  class BucketLevel extends TestHelper {

    private static final String TYPE = "Issue14427Item";

    @Override
    protected void beginTest() {
      database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(1).create();
    }

    /**
     * The issue's scenario: transaction A creates page 0 of an empty bucket, transaction B is kept off it, creates page 1
     * and commits, then A rolls back. Page 0 is never written by any transaction, and page 1 lies past it.
     */
    @Test
    void aRolledBackNewPageLeavesNoNeverWrittenRegionInTheBucketFile() throws Exception {
      final CountDownLatch creatorWrote = new CountDownLatch(1);
      final CountDownLatch mayRollBack = new CountDownLatch(1);
      final AtomicReference<RID> creatorRid = new AtomicReference<>();
      final AtomicReference<Throwable> failure = new AtomicReference<>();

      final Thread creator = new Thread(() -> {
        try {
          database.begin();
          final MutableDocument doc = database.newDocument(TYPE).set("owner", "creator");
          doc.save();
          creatorRid.set(doc.getIdentity());
          creatorWrote.countDown();
          assertThat(mayRollBack.await(30, TimeUnit.SECONDS)).isTrue();
          database.rollback();
        } catch (final Throwable e) {
          failure.set(e);
        } finally {
          creatorWrote.countDown();
          if (database.isTransactionActive())
            database.rollback();
        }
      }, "issue14427-creator");
      creator.start();
      assertThat(creatorWrote.await(30, TimeUnit.SECONDS)).isTrue();
      assertThat(failure.get()).isNull();

      final AtomicReference<RID> committedRid = new AtomicReference<>();
      database.transaction(() -> {
        final MutableDocument doc = database.newDocument(TYPE).set("owner", "committer");
        doc.save();
        committedRid.set(doc.getIdentity());
      });

      mayRollBack.countDown();
      creator.join(60_000);
      assertThat(creator.isAlive()).as("the creator hung").isFalse();
      assertThat(failure.get()).isNull();

      final int maxRecordsInPage = bucket().getMaxRecordsInPage();
      // Not vacuous: the rolled-back transaction held page 0 and the committed record went on the page after it
      assertThat(creatorRid.get().getPosition() / maxRecordsInPage).isZero();
      assertThat(committedRid.get().getPosition() / maxRecordsInPage).isEqualTo(1);

      reopenDatabase();

      final File osFile = bucket().getOSFile();
      assertThat(bucket().getTotalPages()).isEqualTo(2);
      final long fileLength = osFile.length();
      assertThat(fileLength).isEqualTo(2L * bucket().getPageSize());
      // Measured now: a later insert may fill page 0 and so write the region the commit of page 1 left behind
      final long allocated = allocatedBytes(osFile);
      database.transaction(() -> {
        assertThat(database.countType(TYPE, false)).isEqualTo(1);
        assertThat(database.lookupByRID(committedRid.get(), true).asDocument().getString("owner")).isEqualTo("committer");
      });

      // The page nobody wrote reads as an empty page that later inserts may fill, as it always did
      database.transaction(() -> {
        for (int i = 0; i < 10; i++)
          database.newDocument(TYPE).set("owner", "later").set("seq", i).save();
      });
      database.transaction(() -> assertThat(database.countType(TYPE, false)).isEqualTo(11));

      assumeHolesAreObservable(osFile.getParentFile());
      assertThat(allocated).as("bytes the bucket file occupied: a smaller number means a never-written region")
          .isGreaterThanOrEqualTo(fileLength);
    }

    /**
     * No concurrency needed: a transaction creates page 0 of an empty bucket and rolls back, the page number is not handed
     * back, so the next transaction that needs a page creates page 1 and commits it, past a page 0 nobody wrote.
     */
    @Test
    void aNewPageAfterARolledBackOneLeavesNoNeverWrittenRegion() throws Exception {
      database.begin();
      final MutableDocument rolledBack = database.newDocument(TYPE).set("owner", "rolledBack");
      rolledBack.save();
      final RID rolledBackRid = rolledBack.getIdentity();
      database.rollback();

      final AtomicReference<RID> committedRid = new AtomicReference<>();
      database.transaction(() -> {
        final MutableDocument doc = database.newDocument(TYPE).set("owner", "committer");
        doc.save();
        committedRid.set(doc.getIdentity());
      });

      final int maxRecordsInPage = bucket().getMaxRecordsInPage();
      // Not vacuous: the rolled-back transaction took page 0 and the committed record went on the page after it
      assertThat(rolledBackRid.getPosition() / maxRecordsInPage).isZero();
      assertThat(committedRid.get().getPosition() / maxRecordsInPage).isEqualTo(1);

      reopenDatabase();

      final File osFile = bucket().getOSFile();
      assertThat(bucket().getTotalPages()).isEqualTo(2);
      final long fileLength = osFile.length();
      assertThat(fileLength).isEqualTo(2L * bucket().getPageSize());
      final long allocated = allocatedBytes(osFile);
      database.transaction(() -> {
        assertThat(database.countType(TYPE, false)).isEqualTo(1);
        assertThat(database.lookupByRID(committedRid.get(), true).asDocument().getString("owner")).isEqualTo("committer");
      });

      assumeHolesAreObservable(osFile.getParentFile());
      assertThat(allocated).as("bytes the bucket file occupied: a smaller number means a never-written region")
          .isGreaterThanOrEqualTo(fileLength);
    }

    private LocalBucket bucket() {
      return (LocalBucket) database.getSchema().getType(TYPE).getBuckets(false).getFirst();
    }
  }

  /**
   * Skips the calling test unless the file system in {@code dir} both keeps a never-written region as a hole and keeps
   * written zeros allocated: only then does the number of bytes a file occupies tell a hole from a written region.
   */
  private static void assumeHolesAreObservable(final File dir) throws IOException {
    final File sparse = new File(dir, "issue14427-probe-sparse.bin");
    final File dense = new File(dir, "issue14427-probe-dense.bin");
    try {
      final byte[] data = new byte[PAGE_SIZE];
      Arrays.fill(data, (byte) 1);
      try (final RandomAccessFile raw = new RandomAccessFile(sparse, "rw")) {
        raw.write(data);
        raw.seek(32L * PAGE_SIZE);
        raw.write(data);
      }
      try (final RandomAccessFile raw = new RandomAccessFile(dense, "rw")) {
        raw.write(data);
        raw.write(new byte[31 * PAGE_SIZE]);
        raw.write(data);
      }
      final long sparseBytes = allocatedBytes(sparse);
      final long denseBytes = allocatedBytes(dense);
      assumeTrue(sparseBytes >= 0 && denseBytes >= 0, "the file system cannot be asked how many bytes a file occupies");
      assumeTrue(sparseBytes < sparse.length(), "the file system does not keep never-written regions as holes");
      assumeTrue(denseBytes >= dense.length(), "the file system does not keep written zeros allocated");
    } finally {
      sparse.delete();
      dense.delete();
    }
  }

  /** The bytes {@code file} occupies on its file system, or -1 when this platform cannot tell. */
  private static long allocatedBytes(final File file) {
    final String os = System.getProperty("os.name", "").toLowerCase();
    final List<String> command;
    if (os.contains("linux"))
      command = List.of("stat", "-c", "%b %B", file.getAbsolutePath());
    else if (os.contains("mac") || os.contains("bsd"))
      command = List.of("stat", "-f", "%b 512", file.getAbsolutePath());
    else
      return -1;
    try {
      final Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
      final String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
      if (!process.waitFor(30, TimeUnit.SECONDS) || process.exitValue() != 0)
        return -1;
      final String[] parts = output.split("\\s+");
      return Long.parseLong(parts[0]) * Long.parseLong(parts[1]);
    } catch (final IOException | NumberFormatException | ArrayIndexOutOfBoundsException e) {
      return -1;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return -1;
    }
  }
}
