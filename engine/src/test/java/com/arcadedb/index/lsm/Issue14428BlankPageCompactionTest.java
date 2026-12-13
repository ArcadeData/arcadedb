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
package com.arcadedb.index.lsm;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.PageCorruptionException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14428: an LSM index compaction merged a page that reads as all zeros as if it were an empty page. The cursor of such a
 * page yields nothing (entry count 0, mutable flag 0) and raises no error, so the compaction wrote the compacted series without the
 * entries of that page, published it and dropped the source pages: the entries were lost for good while the records stayed (records
 * with no index entry, unique lookups that miss existing keys).
 * <p>
 * An index file has no never-written holes (a page is created with the transaction's own page counter, and with the free position
 * of its values at the maximum content size), so a blank page below the last one means the storage returned wrong bytes. The
 * compaction now refuses to merge it: it fails, logs at SEVERE with the file and the page number, and keeps the old files, so
 * nothing is lost and the operator learns about the storage. The page version is no criterion, the control test is the guard:
 * the last data page of every compacted series is written with version 0.
 * <p>
 * The pages are blanked on disk, with the database closed (outside the page cache), and the database is reopened.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14428BlankPageCompactionTest extends TestHelper {
  private static final String TYPE_NAME = "Doc";
  private static final int    PAGE_SIZE = 4_096;
  private static final int    KEYS      = 3_000;

  @BeforeEach
  void configure() {
    // the compactions of the test are the explicit ones; any compaction finding a compacted sub-index goes full. Set on the global
    // configuration too, which the database that is reopened reads
    GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(0);
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
    GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES.setValue(1);
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
  }

  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    // the fixture damages an index on purpose
    return false;
  }

  @Test
  void aNormalCompactionStillSucceeds() throws Exception {
    createTypeAndIndex();
    insert(0, KEYS);

    LSMTreeIndex index = index();
    compact(index);
    assertThat(index.getMutableIndex().getSubIndex()).as("the first round creates the compacted file").isNotNull();
    assertThat(missingKeys(index, 0, KEYS)).isEmpty();

    // the second round is a full one and reads the compacted series and the empty first page every swap leaves behind
    insert(KEYS, KEYS + 1_000);
    index = index();
    compact(index);
    assertThat(index.getMutableIndex().getSubIndex().getSeriesCount()).isEqualTo(1);
    assertThat(missingKeys(index, 0, KEYS + 1_000)).isEmpty();
  }

  @Test
  void aBlankPageBelowTheLastSealedPageFailsTheIncrementalCompaction() throws Exception {
    createTypeAndIndex();
    insert(0, KEYS);

    final LSMTreeIndexMutable before = index().getMutableIndex();
    final int blankPage = 2;
    assertThat(before.getTotalPages()).as("the fixture needs several sealed pages").isGreaterThan(blankPage + 2);
    final Set<Integer> keysOfBlankPage = keysOfPage(before, blankPage);
    assertThat(keysOfBlankPage).as("the page to blank holds entries").isNotEmpty();
    final int fileId = before.getFileId();
    final String fileName = before.getName();

    blankPageOnDisk(fileId, blankPage);

    final LSMTreeIndex index = index();
    final LSMTreeIndexMutable mutable = index.getMutableIndex();
    final long filesBefore = registeredFiles();
    final List<Integer> missingBefore = missingKeys(index, 0, KEYS);
    assertThat(missingBefore).as("what the blank page hides is exactly its keys").containsExactlyInAnyOrderElementsOf(keysOfBlankPage);

    final List<String> severe = compactExpectingBlankPage(index, blankPage);

    assertThat(severe).as("the refusal is logged at SEVERE with the file and the page number")
        .anySatisfy(message -> assertThat(message).contains(fileName).contains("page " + blankPage));
    assertOldFilesAreKept(index, mutable, fileId, filesBefore);
    assertThat(mutable.getSubIndex()).as("no compacted file may be left behind").isNull();

    // nothing else was touched: the keys of every other page are found, the ones of the blank page are as missing as before, and
    // the records are all there for a rebuild
    assertThat(missingKeys(index, 0, KEYS)).containsExactlyInAnyOrderElementsOf(missingBefore);
    assertThat(database.countType(TYPE_NAME, false)).isEqualTo(KEYS);
  }

  @Test
  void aBlankOpenPageFailsTheCompactionToo() throws Exception {
    createTypeAndIndex();
    insert(0, KEYS);

    final LSMTreeIndexMutable before = index().getMutableIndex();
    final int lastPage = before.getTotalPages() - 1;
    assertThat(lastPage).isGreaterThan(2);
    final int fileId = before.getFileId();

    blankPageOnDisk(fileId, lastPage);

    // a blank page reads as "not mutable", so it was taken for the last SEALED page and merged without a word
    final LSMTreeIndex index = index();
    final LSMTreeIndexMutable mutable = index.getMutableIndex();
    final long filesBefore = registeredFiles();

    compactExpectingBlankPage(index, lastPage);

    assertOldFilesAreKept(index, mutable, fileId, filesBefore);
  }

  @Test
  void aBlankMutablePageFailsTheFullCompactionAndKeepsTheCompactedFile() throws Exception {
    createTypeAndIndex();
    insert(0, 2_000);
    compact(index());
    insert(2_000, KEYS + 2_000);

    final LSMTreeIndexMutable before = index().getMutableIndex();
    final int blankPage = 2;
    assertThat(before.getTotalPages()).as("the fixture needs several sealed pages").isGreaterThan(blankPage + 2);
    final int fileId = before.getFileId();
    final int compactedFileId = before.getSubIndex().getFileId();

    blankPageOnDisk(fileId, blankPage);

    final LSMTreeIndex index = index();
    final LSMTreeIndexMutable mutable = index.getMutableIndex();
    final LSMTreeIndexCompacted compacted = mutable.getSubIndex();
    final int pagesBefore = compacted.getTotalPages();
    final long filesBefore = registeredFiles();
    assertThat(compacted.getSeriesCount()).isEqualTo(1);

    compactExpectingBlankPage(index, blankPage);

    assertOldFilesAreKept(index, mutable, fileId, filesBefore);
    assertThat(mutable.getSubIndex()).as("the compacted file is the one the full compaction found").isSameAs(compacted);
    assertThat(compacted.getFileId()).isEqualTo(compactedFileId);
    assertThat(compacted.getSeriesCount()).isEqualTo(1);
    assertThat(compacted.getTotalPages()).isEqualTo(pagesBefore);
    assertThat(tempFilesOnDisk()).as("the aborted new compacted file must not stay on disk").isNullOrEmpty();
  }

  @Test
  void aBlankPageOfACompactedSeriesFailsTheFullCompaction() throws Exception {
    createTypeAndIndex();
    insert(0, KEYS);
    compact(index());

    final LSMTreeIndexCompacted before = index().getMutableIndex().getSubIndex();
    final int compactedFileId = before.getFileId();
    final int blankPage = before.getTotalPages() / 2;
    assertThat(blankPage).as("a data page of the series").isGreaterThan(2);

    blankPageOnDisk(compactedFileId, blankPage);

    // new entries, so the second round has mutable pages to merge on top of the series
    insert(KEYS, KEYS + 1_000);

    final LSMTreeIndex index = index();
    final LSMTreeIndexMutable mutable = index.getMutableIndex();
    final LSMTreeIndexCompacted compacted = mutable.getSubIndex();
    final int pagesBefore = compacted.getTotalPages();
    final int fileId = mutable.getFileId();
    final long filesBefore = registeredFiles();

    final List<String> severe = new CopyOnWriteArrayList<>();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new SevereCapturingLogger(severe, previous));
    try {
      assertThat(index.scheduleCompaction()).isTrue();
      assertThatThrownBy(index::compact).isInstanceOf(IndexException.class).hasRootCauseInstanceOf(PageCorruptionException.class)
          .hasRootCauseMessage(severe.getFirst());
    } finally {
      LogManager.instance().setLogger(previous);
    }

    assertThat(severe.getFirst()).contains("page " + blankPage).contains("fileId=" + compactedFileId);
    assertOldFilesAreKept(index, mutable, fileId, filesBefore);
    assertThat(mutable.getSubIndex()).isSameAs(compacted);
    assertThat(compacted.getFileId()).isEqualTo(compactedFileId);
    assertThat(compacted.getTotalPages()).isEqualTo(pagesBefore);
    assertThat(compacted.getSeriesCount()).isEqualTo(1);
    assertThat(tempFilesOnDisk()).as("the aborted new compacted file must not stay on disk").isNullOrEmpty();
  }

  @Test
  void aBlankLastPageOfACompactedSeriesFailsTheFullCompaction() throws Exception {
    createTypeAndIndex();
    insert(0, KEYS);
    compact(index());

    final LSMTreeIndexCompacted before = index().getMutableIndex().getSubIndex();
    final int compactedFileId = before.getFileId();
    final int lastPage = before.getTotalPages() - 1;
    assertThat(lastPage).as("a data page of the series").isGreaterThan(2);

    blankPageOnDisk(compactedFileId, lastPage);

    insert(KEYS, KEYS + 1_000);

    final LSMTreeIndex index = index();
    final LSMTreeIndexMutable mutable = index.getMutableIndex();
    final LSMTreeIndexCompacted compacted = mutable.getSubIndex();
    final int pagesBefore = compacted.getTotalPages();
    final int fileId = mutable.getFileId();
    final long filesBefore = registeredFiles();

    // a blank last page of a series reads as "no page of a series": it is skipped, with the series it closes, and the compaction
    // completes without that series
    compactExpectingBlankPage(index, lastPage);

    assertOldFilesAreKept(index, mutable, fileId, filesBefore);
    assertThat(mutable.getSubIndex()).isSameAs(compacted);
    assertThat(compacted.getFileId()).isEqualTo(compactedFileId);
    assertThat(compacted.getTotalPages()).isEqualTo(pagesBefore);
    assertThat(tempFilesOnDisk()).as("no new compacted file may be left on disk").isNullOrEmpty();
  }

  // ---------------------------------------------------------------------------------------------

  /**
   * Runs a compaction that must be refused for the blank page, and returns what was logged at SEVERE.
   */
  private List<String> compactExpectingBlankPage(final LSMTreeIndex index, final int blankPage) {
    final List<String> severe = new CopyOnWriteArrayList<>();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new SevereCapturingLogger(severe, previous));
    try {
      assertThat(index.scheduleCompaction()).isTrue();
      assertThatThrownBy(index::compact).as("the compaction must refuse a page that reads as blank")
          .isInstanceOf(PageCorruptionException.class).hasMessageContaining("page " + blankPage);
    } finally {
      LogManager.instance().setLogger(previous);
    }
    assertThat(severe).isNotEmpty();
    return severe;
  }

  private void assertOldFilesAreKept(final LSMTreeIndex index, final LSMTreeIndexMutable mutable, final int fileId,
      final long filesBefore) {
    assertThat(index.getMutableIndex()).as("the swap must not have run").isSameAs(mutable);
    assertThat(mutable.getFileId()).isEqualTo(fileId);
    final DatabaseInternal db = (DatabaseInternal) database;
    assertThat(db.getFileManager().existsFile(fileId)).as("the mutable file is still registered").isTrue();
    assertThat(new File(db.getFileManager().getFile(fileId).getFilePath())).as("the mutable file is still on disk").exists();
    assertThat(registeredFiles()).as("no file may be added or dropped").isEqualTo(filesBefore);
    assertThat(index.isCompacting()).as("the status goes back to available").isFalse();
  }

  private void createTypeAndIndex() {
    final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
    type.createProperty("id", Integer.class);
    database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "id" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(PAGE_SIZE).create();
  }

  private void insert(final int fromInclusive, final int toExclusive) {
    // batches, so the pages are written by several commits
    for (int from = fromInclusive; from < toExclusive; from += 500) {
      final int batchFrom = from;
      final int batchTo = Math.min(toExclusive, from + 500);
      database.transaction(() -> {
        for (int i = batchFrom; i < batchTo; ++i)
          database.newDocument(TYPE_NAME).set("id", i).save();
      });
    }
  }

  private void compact(final LSMTreeIndex index) throws Exception {
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
  }

  private LSMTreeIndex index() {
    return (LSMTreeIndex) database.getSchema().getType(TYPE_NAME).getAllIndexes(false).iterator().next().getIndexesOnBuckets()[0];
  }

  private Set<Integer> keysOfPage(final LSMTreeIndexMutable mutable, final int pageNumber) throws IOException {
    final Set<Integer> keys = new HashSet<>();
    final LSMTreeIndexUnderlyingPageCursor cursor = mutable.newPageIterator(pageNumber, -1, true);
    try {
      while (cursor.hasNext()) {
        cursor.next();
        keys.add((Integer) cursor.getKeys()[0]);
      }
    } finally {
      cursor.close();
    }
    return keys;
  }

  /**
   * The keys of {@code [from, to)} an index lookup does not find.
   */
  private List<Integer> missingKeys(final LSMTreeIndex index, final int fromInclusive, final int toExclusive) {
    final List<Integer> missing = new ArrayList<>();
    database.transaction(() -> {
      for (int key = fromInclusive; key < toExclusive; ++key) {
        final IndexCursor cursor = index.get(new Object[] { key });
        if (!cursor.hasNext())
          missing.add(key);
      }
    });
    return missing;
  }

  /**
   * Overwrites a page of a file of the database with zeros, as a storage returning wrong bytes does, with the database closed so
   * that no cache holds the real page, and reopens the database.
   */
  private void blankPageOnDisk(final int fileId, final int pageNumber) throws IOException {
    final String path = ((DatabaseInternal) database).getFileManager().getFile(fileId).getFilePath();
    database.close();

    try (final RandomAccessFile file = new RandomAccessFile(path, "rw")) {
      assertThat(file.length()).as("the page to blank is inside the file").isGreaterThanOrEqualTo((long) (pageNumber + 1) * PAGE_SIZE);
      file.seek((long) pageNumber * PAGE_SIZE);
      file.write(new byte[PAGE_SIZE]);
    }

    reopenDatabase();
  }

  private long registeredFiles() {
    return ((DatabaseInternal) database).getFileManager().getFiles().stream().filter(Objects::nonNull).count();
  }

  private File[] tempFilesOnDisk() {
    return new File(((DatabaseInternal) database).getDatabasePath()).listFiles((d, n) -> n.contains("temp_"));
  }

  /**
   * Records the formatted SEVERE messages, and forwards every record to the logger it replaces.
   */
  private static final class SevereCapturingLogger implements Logger {
    private final List<String> severe;
    private final Logger       delegate;

    private SevereCapturingLogger(final List<String> severe, final Logger delegate) {
      this.severe = severe;
      this.delegate = delegate;
    }

    private void capture(final Level level, final String message, final Object... args) {
      if (message == null || level.intValue() < Level.SEVERE.intValue())
        return;
      String formatted = message;
      if (args != null && args.length > 0) {
        try {
          formatted = message.formatted(args);
        } catch (final Exception ignored) {
          // the raw template is good enough for the substring matching of the test
        }
      }
      severe.add(formatted);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception,
        final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5,
        final Object arg6, final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11,
        final Object arg12, final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      capture(level, message, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15, arg16,
          arg17);
      delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
          arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception,
        final String context, final Object... args) {
      capture(level, message, args);
      delegate.log(requester, level, message, exception, context, args);
    }

    @Override
    public void flush() {
      delegate.flush();
    }
  }
}
