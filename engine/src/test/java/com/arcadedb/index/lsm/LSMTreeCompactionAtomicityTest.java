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
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.PageCorruptionException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import java.io.File;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.logging.Level;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * #4946: a failed compaction must be atomic. Leaf pages are flushed eagerly during the merge with no WAL;
 * if compact() throws after some were written (I/O error, interrupt), the orphans used
 * to stay counted in the in-RAM page count - invisible at first (page 0's series counter was never bumped)
 * but PUBLISHED by the NEXT successful round, whose setCompactedTotalPages() writes getTotalPages(): stale
 * duplicates re-exposing tombstoned entries and a malformed partial series walked by positional logic. And
 * when the FIRST compaction failed (no sub-index yet), the freshly registered compacted file was never
 * linked nor dropped, so every failed round leaked another file.
 * <p>
 * The deterministic failure hook throws after a complete compacted series has been written but before the
 * mutable/compacted file swap publishes it. This exercises the same rollback boundary without depending on
 * root-page overflow, which the bounded compacted writer now prevents.
 */
class LSMTreeCompactionAtomicityTest {
  @Nested
  class FailedCompactionRound extends TestHelper {
    private static final String TYPE_NAME = "Doc";

    @BeforeEach
    @Override
    public void beforeTest() {
      // Disable AUTO compaction (see LSMTreeCompactionCorrectnessTest: the database snapshots this into its own
      // context configuration, so it is also set on the instance in createType).
      GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(0);
    }

    private LSMTreeIndex createType() {
      database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);

      final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
      type.createProperty("email", String.class);
      // Small pages make each injected failure leave several unpublished compacted pages to roll back.
      database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "email" })
          .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).withPageSize(1024).create();
      return (LSMTreeIndex) database.getSchema().getType(TYPE_NAME).getAllIndexes(false).iterator().next().getIndexesOnBuckets()[0];
    }

    /**
     * dropFile leaves a null slot in FileManager.getFiles() (ids are never reused), so size() cannot detect a
     * leak: count the REAL registered files instead, and pair it with the on-disk temp-file check below.
     */
    private long registeredFiles() {
      return ((DatabaseInternal) database).getFileManager().getFiles().stream().filter(java.util.Objects::nonNull).count();
    }

    private java.io.File[] tempFilesOnDisk() {
      return new java.io.File(((DatabaseInternal) database).getDatabasePath())
          .listFiles((d, n) -> n.contains("temp_"));
    }

    private void insert(final int from, final int to, final int keyLength) {
      database.transaction(() -> {
        for (int i = from; i < to; i++) {
          final String pad = "k".repeat(keyLength);
          database.newDocument(TYPE_NAME).set("email", pad + "-" + String.format("%08d", i)).save();
        }
      });
    }

    private void compactWithInjectedFailure(final LSMTreeIndex index) throws Exception {
      LSMTreeIndexCompactor.setCompactionTestHook(compactedIndex -> {
        throw new IOException("injected failure after compacted series write");
      });
      try {
        assertThat(index.scheduleCompaction()).as("compaction scheduled").isTrue();
        assertThatThrownBy(index::compact)
            .as("the compaction must fail after writing an unpublished compacted series")
            .isInstanceOf(IOException.class)
            .hasMessageContaining("injected failure after compacted series write");
      } finally {
        LSMTreeIndexCompactor.setCompactionTestHook(null);
      }
    }

    @Test
    void failedFirstCompactionDropsTempFileAndDoesNotLeakPerRound() throws Exception {
      final LSMTreeIndex index = createType();
      // Enough long keys that the FIRST round writes several compacted pages before the injected failure.
      insert(0, 3_000, 60);

      assertThat(index.getMutableIndex().getSubIndex()).as("no sub-index before the first compaction").isNull();
      final long filesBefore = registeredFiles();

      compactWithInjectedFailure(index);

      assertThat(index.getMutableIndex().getSubIndex())
          .as("the failed first compaction must not link the compacted index").isNull();
      assertThat(registeredFiles())
          .as("the failed first compaction must drop the TEMP compacted file it registered (#4946)")
          .isEqualTo(filesBefore);
      assertThat(tempFilesOnDisk()).as("no temp compacted file may remain on disk (#4946)").isNullOrEmpty();

      // The issue's leak: every further failed round used to register (and orphan) ANOTHER file.
      compactWithInjectedFailure(index);
      assertThat(registeredFiles())
          .as("repeated failed compactions must not leak one file per round (#4946)")
          .isEqualTo(filesBefore);
      assertThat(tempFilesOnDisk()).as("no temp compacted files may accumulate on disk (#4946)").isNullOrEmpty();

      // The index itself is untouched: the mutable side still answers correctly.
      assertThat(database.query("sql", "SELECT count(*) as c FROM " + TYPE_NAME + " WHERE email = ?",
          "k".repeat(60) + "-" + String.format("%08d", 1234)).next().<Long>getProperty("c")).isEqualTo(1L);
    }

    @Test
    void failedLaterCompactionRollsBackPageCountSoOrphansAreNeverPublished() throws Exception {
      final LSMTreeIndex index = createType();

      // Round 1: small (short keys, few leaf pages) - succeeds and links the sub-index.
      insert(0, 120, 8);
      assertThat(index.scheduleCompaction()).isTrue();
      assertThat(index.compact()).as("the small first round must succeed").isTrue();
      assertThat(index.getMutableIndex().getSubIndex()).isNotNull();

      final int pagesBeforeFailedRound = index.getMutableIndex().getSubIndex().getTotalPages();

      // Round 2 fails after writing another complete but still unpublished compacted series.
      insert(120, 3_120, 60);
      compactWithInjectedFailure(index);

      assertThat(index.getMutableIndex().getSubIndex().getTotalPages())
          .as("the failed round must roll the in-RAM page count back, or the next successful round's "
              + "setCompactedTotalPages() publishes the orphan pages as live series content (#4946)")
          .isEqualTo(pagesBeforeFailedRound);

      // The data is still fully correct after the failed round (served by round 1's series + the mutable side).
      assertThat(database.query("sql", "SELECT count(*) as c FROM " + TYPE_NAME + " WHERE email = ?",
          "k".repeat(8) + "-" + String.format("%08d", 42)).next().<Long>getProperty("c")).isEqualTo(1L);
      assertThat(database.query("sql", "SELECT count(*) as c FROM " + TYPE_NAME + " WHERE email = ?",
          "k".repeat(60) + "-" + String.format("%08d", 1500)).next().<Long>getProperty("c")).isEqualTo(1L);
    }

    // ===== Issue #4960 =====
    /*
     * Regression test for the {@link LSMTreeIndex#close()} finding in issue #4960: close() only CASed
     * {@code AVAILABLE -> UNAVAILABLE}, so when a compaction was merely SCHEDULED (not yet running) the CAS
     * failed and close() silently did nothing - the index files stayed open and the compactor could still
     * kick in against a closing database. A scheduled-but-not-started compaction is now cancelled and the
     * index closed; an actually running compaction is logged loudly instead of being ignored in silence.
     */
    @Test
    @DisplayName("#4960 close cancels scheduled compaction")
    void closeCancelsScheduledCompaction() throws Exception {
      database.transaction(() -> {
        database.getSchema().createDocumentType("CloseIdx").createProperty("id", Type.INTEGER);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "CloseIdx", "id");
        for (int i = 0; i < 10; i++)
          database.newDocument("CloseIdx").set("id", i).save();
      });

      final LSMTreeIndex lsm = Arrays.stream(database.getSchema().getIndexes())
          .filter(LSMTreeIndex.class::isInstance)
          .map(LSMTreeIndex.class::cast)
          .findFirst()
          .orElseThrow();

      assertThat(lsm.scheduleCompaction()).isTrue();

      // Issue #5971: the insert above commits with the default asyncFlush=true (TransactionContext), which only
      // QUEUES the dirty pages on PageManagerFlushThread - it does not guarantee they have reached disk yet.
      // IndexInternal.close()'s contract (see its Javadoc) is that the caller must not call it until pending pages
      // are flushed; the real LocalDatabase close path honors this by running PageManager.waitAllPagesOfDatabaseAreFlushed()
      // before ever closing index files. This test calls the index's close() directly and in isolation, so it must
      // uphold that same precondition itself - otherwise the flush thread later finds the file closed under it
      // (PageManager.flushPage() throws DatabaseMetadataException), the page is left unflushed, and the WAL-preserving
      // recovery path that follows produces a torn index page instead of a clean one.
      assertThat(PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();

      lsm.close();

      assertThat(lsm.status.get())
          .as("close() must cancel a scheduled-but-not-started compaction and mark the index unavailable")
          .isEqualTo(IndexInternal.INDEX_STATUS.UNAVAILABLE);

      // A cancelled schedule must not be compactable afterwards.
      assertThat(lsm.compact()).isFalse();

      reopenDatabase();
    }
  }

  /**
   * An LSM index compaction merged a page that reads as all zeros as if it were an empty page. The cursor of such a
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
   */
  @Nested
  class BlankPageCompaction extends TestHelper {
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

    // Regression: #14428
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

    // Regression: #14428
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

    // Regression: #14428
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

    // Regression: #14428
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

    // Regression: #14428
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

    // Regression: #14428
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

  /**
   * A compaction deleted its source files (the previous mutable file, and on a full compaction the previous
   * compacted file) before the pages of the new files were durable. Those pages are written WITHOUT the WAL and were never
   * forced, so a power loss or an OS crash in that window lost the index entries for good: the WAL had nothing to replay and the
   * source pages were gone. The records stayed, with no index entry.
   * {@link #theFilesTheSwapPublishesAreForcedBeforeTheReplacedFilesAreDropped()} checks that the files are forced at that point.
   * <p>
   * The process-kill variants guard the other half of the same window: the full pages of a series are first queued to the
   * asynchronous flush, and only the synchronous rewrite of the whole series when it is finished (and the wait before the swap)
   * keeps a kill from finding them still queued. The kill is simulated with the page flush held back
   * ({@link PageManager#suspendFlushAndExecute}) while the compaction runs, and {@link DatabaseInternal#kill()} inside it, which
   * drops every page the flush did not write: exactly what a process kill leaves on disk.
   * <p>
   * The failure variants force a file to fail its fsync ({@link LSMTreeIndex#setForceFailureTestHook}): the compaction, or the
   * {@code REBUILD INDEX} that publishes its result the same way, must then leave the index on the files it had, drop the new ones
   * and succeed on the next attempt.
   *
   */
  @Nested
  class CompactionDurability extends TestHelper {
    private static final String TYPE_NAME = "Event";
    private static final int    ROUND     = 3_000;

    // Regression: #14462
    @Test
    void aFirstCompactionWhosePagesAreNotOnDiskLosesNoKeyToACrash() throws Exception {
      createType();
      insert(0, ROUND);

      compactWithTheFlushHeldBackThenCrash();

      assertEveryKeyFoundAfterReopen(ROUND);
    }

    // Regression: #14462
    @Test
    void aLaterIncrementalRoundWhosePagesAreNotOnDiskLosesNoKeyToACrash() throws Exception {
      createType();
      insert(0, ROUND);
      compact();
      assertThat(bucketIndex().getMutableIndex().getSubIndex()).isNotNull();

      insert(ROUND, ROUND);
      compactWithTheFlushHeldBackThenCrash();

      assertEveryKeyFoundAfterReopen(2 * ROUND);
    }

    // Regression: #14462
    @Test
    void aFullCompactionWhosePagesAreNotOnDiskLosesNoKeyToACrash() throws Exception {
      createType();
      insert(0, ROUND);
      compact();
      final LSMTreeIndexCompacted firstCompacted = bucketIndex().getMutableIndex().getSubIndex();
      assertThat(firstCompacted).isNotNull();

      // the next round merges every series into a NEW compacted file and retires the one above
      ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
      insert(ROUND, ROUND);
      compactWithTheFlushHeldBackThenCrash();

      assertEveryKeyFoundAfterReopen(2 * ROUND);
    }

    // Regression: #14462
    /**
     * The files a swap publishes must be on the disk, forced, by the time the source files can go: the schema the swap saved
     * names them, and the files they replace are dropped right after this point. A page only in the OS cache is lost to a power
     * loss or an OS crash, which used to lose the index entries of the series for good (the WAL never had them). Checked on the
     * first round (new compacted file), on an incremental round (series appended to it) and on a full compaction (new file
     * again), at the point between the schema save and the drop of the replaced files.
     * <p>
     * No page of those files may be left in the flush queue either: that is also what keeps the rename of a new compacted file
     * ({@code removeTempSuffix()}, inside the swap) from meeting a queued page of it.
     */
    @Test
    void theFilesTheSwapPublishesAreForcedBeforeTheReplacedFilesAreDropped() throws Exception {
      createType();
      insert(0, ROUND);
      assertPublishedFilesDurableAtTheSwap();

      insert(ROUND, ROUND);
      assertPublishedFilesDurableAtTheSwap();

      ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
      final LSMTreeIndexCompacted beforeFull = bucketIndex().getMutableIndex().getSubIndex();
      insert(2 * ROUND, ROUND);
      assertPublishedFilesDurableAtTheSwap();
      assertThat(bucketIndex().getMutableIndex().getSubIndex()).as("the last round must be a full compaction").isNotSameAs(beforeFull);

      assertEveryKeyFoundAfterReopen(3 * ROUND);
    }

    // Regression: #14462
    /**
     * A swap whose new mutable file cannot be forced (the disk refuses the fsync) must not be published: published, the commits
     * that follow go into a file the schema on disk does not name, and a restart replays them into a file the index never opens.
     * The round fails before the publication instead, the replaced files stay the live ones, the header of the compacted file
     * publishes what it published before (so the series of the round stay unpublished and are overwritten by the next one) and
     * the new mutable file is dropped. Checked on the first, an incremental and a full round, each retried once the disk accepts
     * the fsync again.
     */
    @Test
    void aSwapWhoseNewMutableFileCannotBeForcedIsNotPublished() throws Exception {
      createType();
      insert(0, ROUND);
      assertRoundRefused(component -> component instanceof LSMTreeIndexMutable, true, ROUND);
      compact();

      insert(ROUND, ROUND);
      assertRoundRefused(component -> component instanceof LSMTreeIndexMutable, true, 2 * ROUND);
      compact();

      ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
      final LSMTreeIndexCompacted beforeFull = bucketIndex().getMutableIndex().getSubIndex();
      insert(2 * ROUND, ROUND);
      assertRoundRefused(component -> component instanceof LSMTreeIndexMutable, true, 3 * ROUND);
      compact();
      assertThat(bucketIndex().getMutableIndex().getSubIndex()).as("the last round must be a full compaction").isNotSameAs(beforeFull);

      assertEveryKeyFoundAfterReopen(3 * ROUND);
    }

    // Regression: #14462
    /**
     * The series a round wrote, or their bloom filter, cannot be forced: the round is refused before its swap, rolled back, and
     * retried later ({@link LSMTreeIndex#compact()} answers false). Checked on the first, an incremental and a full round.
     */
    @Test
    void aRoundWhoseSeriesCannotBeForcedIsRolledBack() throws Exception {
      createType();
      insert(0, ROUND);
      assertRoundRefused(component -> component instanceof LSMTreeIndexCompacted, false, ROUND);
      compact();

      insert(ROUND, ROUND);
      assertRoundRefused(component -> component instanceof LSMTreeIndexBloomFilter, false, 2 * ROUND);
      compact();

      ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
      insert(2 * ROUND, ROUND);
      assertRoundRefused(component -> component instanceof LSMTreeIndexCompacted, false, 3 * ROUND);
      compact();

      assertEveryKeyFoundAfterReopen(3 * ROUND);
    }

    // Regression: #14462
    /**
     * {@code REBUILD INDEX} writes the new compacted file with the sorted bulk loader and publishes it as a full compaction does,
     * dropping the files it replaces. A new file that cannot be forced fails the rebuild before the publication: the index keeps
     * the files it had, and the new ones are dropped.
     */
    @Test
    void aRebuildWhoseFilesCannotBeForcedKeepsTheIndexItHad() throws Exception {
      createType();
      insert(0, ROUND);
      compact();
      insert(ROUND, ROUND);

      for (final Predicate<PaginatedComponent> failing : List.<Predicate<PaginatedComponent>>of(
          component -> component instanceof LSMTreeIndexMutable, component -> component instanceof LSMTreeIndexCompacted)) {
        final LSMTreeIndexMutable mutableBefore = bucketIndex().getMutableIndex();
        final LSMTreeIndexCompacted compactedBefore = mutableBefore.getSubIndex();
        final Set<String> filesBefore = indexFilesOnDisk();

        LSMTreeIndex.setForceFailureTestHook(failing);
        try {
          assertThatThrownBy(() -> database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`")).as("rebuild")
              .isNotNull();
        } finally {
          LSMTreeIndex.setForceFailureTestHook(null);
        }

        assertThat(bucketIndex().getMutableIndex()).as("live mutable file").isSameAs(mutableBefore);
        assertThat(bucketIndex().getMutableIndex().getSubIndex()).as("live compacted file").isSameAs(compactedBefore);
        assertThat(indexFilesOnDisk()).as("index files").isEqualTo(filesBefore);
        assertThat(countByIndex(2 * ROUND)).as("keys found through the index").isEqualTo(2 * ROUND);
      }

      database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`");
      assertEveryKeyFoundAfterReopen(2 * ROUND);
    }

    private void assertRoundRefused(final Predicate<PaginatedComponent> failing, final boolean throwsFromTheSwap, final int keys)
        throws Exception {
      final LSMTreeIndex index = bucketIndex();
      final LSMTreeIndexMutable mutableBefore = index.getMutableIndex();
      final LSMTreeIndexCompacted compactedBefore = mutableBefore.getSubIndex();
      final int publishedBefore = compactedBefore != null ? compactedBefore.getPublishedTotalPages() : -1;
      final int pagesBefore = compactedBefore != null ? compactedBefore.getTotalPages() : -1;
      final Set<String> filesBefore = indexFilesOnDisk();

      LSMTreeIndex.setForceFailureTestHook(failing);
      try {
        assertThat(index.scheduleCompaction()).isTrue();
        if (throwsFromTheSwap)
          assertThatThrownBy(index::compact).as("compaction").hasRootCauseInstanceOf(IOException.class)
              .rootCause().hasMessageContaining("could not be forced to the disk");
        else
          assertThat(index.compact()).as("compaction").isFalse();
      } finally {
        LSMTreeIndex.setForceFailureTestHook(null);
      }

      assertThat(index.getMutableIndex()).as("live mutable file").isSameAs(mutableBefore);
      assertThat(index.getMutableIndex().getSubIndex()).as("live compacted file").isSameAs(compactedBefore);
      if (compactedBefore != null) {
        assertThat(compactedBefore.getPublishedTotalPages()).as("pages the compacted header publishes").isEqualTo(publishedBefore);
        assertThat(compactedBefore.getTotalPages()).as("pages of the compacted file").isEqualTo(pagesBefore);
      }
      assertThat(indexFilesOnDisk()).as("index files: the ones of the refused round are dropped").isEqualTo(filesBefore);
      assertThat(countByIndex(keys)).as("keys found through the index").isEqualTo(keys);
    }

    private Set<String> indexFilesOnDisk() {
      final Set<String> names = new TreeSet<>();
      final String[] files = new File(database.getDatabasePath()).list();
      if (files != null)
        for (final String name : files)
          if (name.endsWith("idx"))
            names.add(name);
      return names;
    }

    private void assertPublishedFilesDurableAtTheSwap() throws Exception {
      final LSMTreeIndex index = bucketIndex();
      final List<String> notDurable = new ArrayList<>();
      final List<String> checked = new ArrayList<>();
      LSMTreeIndex.setAfterSwapTestHook(() -> {
        final LSMTreeIndexMutable newMutable = index.getMutableIndex();
        final LSMTreeIndexCompacted compacted = newMutable.getSubIndex();
        checkDurable(newMutable, notDurable, checked);
        checkDurable(compacted, notDurable, checked);
        if (compacted.getBloomFilter() != null)
          checkDurable(compacted.getBloomFilter(), notDurable, checked);
      });
      try {
        compact();
      } finally {
        LSMTreeIndex.setAfterSwapTestHook(null);
      }
      // the new mutable file, the compacted file and its bloom filter (on by default)
      assertThat(checked).as("the swap must have run").hasSize(3);
      assertThat(notDurable).as("published files not durable when the replaced files can be dropped").isEmpty();
    }

    private void checkDurable(final PaginatedComponent component, final List<String> notDurable, final List<String> checked) {
      final DatabaseInternal db = (DatabaseInternal) database;
      checked.add(component.getName());
      if (((PaginatedComponentFile) db.getFileManager().getFile(component.getFileId())).isModifiedSinceLastSync())
        notDurable.add(component.getName() + " written since its last fsync");
      for (int pageNumber = 0; pageNumber < component.getTotalPages(); ++pageNumber)
        if (db.getPageManager().getPendingVersionOfPage(new PageId(db, component.getFileId(), pageNumber)) > -1)
          notDurable.add(component.getName() + "#" + pageNumber + " still queued for the flush");
    }

    private void compactWithTheFlushHeldBackThenCrash() throws Exception {
      final DatabaseInternal db = (DatabaseInternal) database;
      // what the inserts committed is on disk already: only the compaction's own pages are held back below
      assertThat(db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db)).isTrue();

      final LSMTreeIndex index = bucketIndex();
      db.getPageManager().suspendFlushAndExecute(db, () -> {
        try {
          // the compactor directly: LSMTreeIndex.compact() postpones a compaction while the flush is suspended, and the point is
          // a compaction whose pages the flush has not written yet when it publishes
          new LSMTreeIndexCompactor().compact(index);
        } catch (final TimeoutException e) {
          // the compaction refused to publish files that are not on the disk: it is retried later, nothing is lost
        }
        db.kill();
      });
      // releases the killed instance (as IndexHeaderPageReplayedOnRecoveryTest does): the next open recovers from what is on disk
      database.close();

      database = factory.open();
    }

    private void assertEveryKeyFoundAfterReopen(final int keys) throws Exception {
      assertThat(database.countType(TYPE_NAME, false)).as("records").isEqualTo(keys);
      assertThat(countByIndex(keys)).as("keys found through the index").isEqualTo(keys);

      reopenDatabase();
      assertThat(countByIndex(keys)).as("keys found through the index after a clean reopen").isEqualTo(keys);

      // the index compacts again on what the crash left behind
      compact();
      reopenDatabase();
      assertThat(countByIndex(keys)).as("keys found through the index after a further compaction").isEqualTo(keys);
    }

    private void compact() throws Exception {
      final LSMTreeIndex index = bucketIndex();
      assertThat(index.scheduleCompaction()).isTrue();
      index.compact();
    }

    private void createType() {
      database.transaction(() -> {
        final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
        type.createProperty("eid", Type.INTEGER);
        database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "eid" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
            .withPageSize(4_096).create();
      });
    }

    private void insert(final int from, final int count) {
      database.transaction(() -> {
        for (int i = from; i < from + count; i++)
          database.newDocument(TYPE_NAME).set("eid", i).save();
      });
    }

    private TypeIndex typeIndex() {
      return database.getSchema().getType(TYPE_NAME).getIndexesByProperties("eid").getFirst();
    }

    private LSMTreeIndex bucketIndex() {
      return (LSMTreeIndex) typeIndex().getIndexesOnBuckets()[0];
    }

    private long countByIndex(final int keys) {
      long found = 0;
      for (int i = 0; i < keys; i++)
        if (typeIndex().get(new Object[] { i }).hasNext())
          ++found;
      return found;
    }
  }

  /**
   * A process killed in the middle of an incremental round leaves the pages of that round in the compacted file, past the ones the
   * header publishes. The rollback of a failed round (#4946) lives in RAM, so the reopened database took the page count from the size of
   * the file, and the next round started after those pages and published them: a series with no root page, which every later lookup of
   * the index failed on ("invalid content position 0 is &lt; of 21"), while CHECK DATABASE reported nothing.
   */
  // Regression: #16394
  @Nested
  class KilledCompactionRound extends TestHelper {
    private static final String TYPE_NAME = "Killed";
    private static final int    PAGE_SIZE = 4_096;
    private static final int    ROUND     = 3_000;

    @BeforeEach
    void configure() {
      // the compactions of the test are the explicit ones, and incremental
      GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(0);
      database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
    }

    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      // one test damages the index on purpose, the others check it themselves
      return false;
    }

    @ParameterizedTest
    @CsvSource({ "true,true", "true,false", "false,true", "false,false" })
    void theNextRoundsWriteOverThePagesOfTheKilledOne(final boolean unique, final boolean killedHalfWay) throws Exception {
      createType(unique);
      insert(0, ROUND);
      compact();
      insert(ROUND, ROUND);
      compactAndKill(killedHalfWay);

      LSMTreeIndexCompacted compacted = bucketIndex().getMutableIndex().getSubIndex();
      final int publishedPages = compacted.getPublishedTotalPages();
      assertThat(compacted.getTotalPages()).as("the killed round left pages behind").isGreaterThan(publishedPages + 1);
      assertEveryKeyFound(0, 2 * ROUND);

      // a key the unpublished series holds, and the published one does not
      delete(ROUND + 7);
      insert(2 * ROUND, ROUND);
      compact();
      compacted = bucketIndex().getMutableIndex().getSubIndex();
      assertThat(compacted.getSeriesCount()).as("the published series and the one of the round after the kill").isEqualTo(2);
      assertHealthy(3 * ROUND, unique);

      insert(3 * ROUND, ROUND);
      compact();
      assertThat(bucketIndex().getMutableIndex().getSubIndex().getSeriesCount()).isEqualTo(3);
      assertHealthy(4 * ROUND, unique);

      reopenDatabase();
      assertHealthy(4 * ROUND, unique);
    }

    @Test
    void aSecondKillLeavesNothingBehindEither() throws Exception {
      createType(true);
      insert(0, ROUND);
      compact();
      insert(ROUND, ROUND);
      compactAndKill(true);
      delete(ROUND + 7);
      compactAndKill(true);

      compact();
      assertThat(bucketIndex().getMutableIndex().getSubIndex().getSeriesCount()).isEqualTo(2);
      assertHealthy(2 * ROUND, true);
    }

    /** An index rebuilt with no entries has a compacted file that publishes 0 pages and holds only its header page. */
    @Test
    void theFirstRoundAfterARebuildWithNoEntriesIsKilled() throws Exception {
      createType(true);
      database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`");
      final LSMTreeIndexCompacted empty = bucketIndex().getMutableIndex().getSubIndex();
      assertThat(empty).as("the rebuild attaches a compacted file").isNotNull();
      assertThat(empty.getPublishedTotalPages()).isLessThan(2);

      insert(0, 2 * ROUND);
      compactAndKill(true);
      delete(ROUND + 7);
      compact();
      assertHealthy(2 * ROUND, true);
    }

    /** What a header page the storage returned as zeros published is unknown: nothing may be written over it. */
    @Test
    void aBlankHeaderPageFailsTheRound() throws Exception {
      createType(true);
      insert(0, ROUND);
      compact();
      insert(ROUND, ROUND);

      final File file = compactedFile();
      database.close();
      final byte[] before;
      try (final RandomAccessFile raw = new RandomAccessFile(file, "rw")) {
        raw.write(new byte[PAGE_SIZE]);
      }
      before = Files.readAllBytes(file.toPath());
      database = factory.open();

      final LSMTreeIndex index = bucketIndex();
      assertThat(index.scheduleCompaction()).isTrue();
      assertThatThrownBy(index::compact).isInstanceOf(PageCorruptionException.class).hasMessageContaining("page 0");
      assertThat(Files.readAllBytes(file.toPath())).as("the compacted file").isEqualTo(before);
    }

    /** The state an index is left in by a version that published the pages of a killed round. */
    @Test
    void checkDatabaseReportsASeriesWithNoRootPageAndFixRebuildsIt() throws Exception {
      createType(true);
      insert(0, ROUND);
      compact();
      final int rootOfSecondSeries = bucketIndex().getMutableIndex().getSubIndex().getTotalPages();
      insert(ROUND, ROUND);
      compact();

      final File file = compactedFile();
      database.close();
      try (final RandomAccessFile raw = new RandomAccessFile(file, "rw")) {
        raw.seek((long) rootOfSecondSeries * PAGE_SIZE);
        raw.write(new byte[PAGE_SIZE]);
      }
      database = factory.open();

      assertThat(bucketIndex().checkIntegrity()).anySatisfy(
          problem -> assertThat(problem).contains("page " + rootOfSecondSeries).contains("never written"));
      final Result check = database.command("sql", "CHECK DATABASE").next();
      assertThat(check.<Collection<String>>getProperty("corruptedIndexes")).contains(bucketIndex().getName());

      database.command("sql", "CHECK DATABASE FIX");
      assertThat(bucketIndex().checkIntegrity()).isEmpty();
      assertEveryKeyFound(0, 2 * ROUND);
    }

    /**
     * Runs a round and kills the process once it wrote a complete series, before the swap. {@code halfWay} takes the file to where a
     * kill in the middle of the series finds it: the root page, written last, reads as zeros, and the last data page is torn.
     */
    private void compactAndKill(final boolean halfWay) throws Exception {
      final DatabaseInternal db = (DatabaseInternal) database;
      final File file = compactedFile();
      final int publishedPages = Math.max(1, bucketIndex().getMutableIndex().getSubIndex().getPublishedTotalPages());
      final AtomicBoolean killed = new AtomicBoolean();
      LSMTreeIndexCompactor.setCompactionTestHook(compacted -> {
        db.kill();
        killed.set(true);
        throw new IOException("killed");
      });
      try {
        new LSMTreeIndexCompactor().compact(bucketIndex());
      } catch (final Exception e) {
        // what the killed instance does from here on reaches no file
        if (!killed.get())
          throw e;
      } finally {
        LSMTreeIndexCompactor.setCompactionTestHook(null);
      }
      assertThat(killed).as("the round reached the kill").isTrue();
      database.close();

      if (halfWay)
        try (final RandomAccessFile raw = new RandomAccessFile(file, "rw")) {
          raw.seek((long) publishedPages * PAGE_SIZE);
          raw.write(new byte[PAGE_SIZE]);
          raw.setLength(raw.length() - PAGE_SIZE / 2);
        }
      database = factory.open();
    }

    private void assertHealthy(final int keys, final boolean unique) {
      assertThat(bucketIndex().checkIntegrity()).isEmpty();
      assertEveryKeyFound(0, ROUND + 7);
      assertThat(typeIndex().get(new Object[] { ROUND + 7 }).hasNext()).as("the deleted key").isFalse();
      assertEveryKeyFound(ROUND + 8, keys);
      assertThat(typeIndex().countEntries()).isEqualTo(keys - 1L);
      if (unique)
        assertThatThrownBy(() -> insert(ROUND + 8, 1)).isInstanceOf(DuplicatedKeyException.class);
      final Result check = database.command("sql", "CHECK DATABASE").next();
      assertThat(check.<Number>getProperty("totalErrors").longValue()).isZero();
      assertThat(check.<Collection<String>>getProperty("corruptedIndexes")).isNullOrEmpty();
    }

    private void assertEveryKeyFound(final int from, final int to) {
      for (int i = from; i < to; i++) {
        final IndexCursor cursor = typeIndex().get(new Object[] { i });
        assertThat(cursor.hasNext()).as("key %d", i).isTrue();
        cursor.next();
        assertThat(cursor.hasNext()).as("a second entry of key %d", i).isFalse();
      }
    }

    private File compactedFile() {
      return new File(((DatabaseInternal) database).getFileManager()
          .getFile(bucketIndex().getMutableIndex().getSubIndex().getFileId()).getFilePath());
    }

    private void compact() throws Exception {
      final LSMTreeIndex index = bucketIndex();
      assertThat(index.scheduleCompaction()).isTrue();
      assertThat(index.compact()).isTrue();
    }

    private void createType(final boolean unique) {
      database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create().createProperty("eid", Type.INTEGER);
      database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "eid" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(unique)
          .withPageSize(PAGE_SIZE).create();
    }

    private void delete(final int key) {
      database.transaction(() -> database.command("sql", "DELETE FROM " + TYPE_NAME + " WHERE eid = ?", key));
    }

    private void insert(final int from, final int count) {
      database.transaction(() -> {
        for (int i = from; i < from + count; i++)
          database.newDocument(TYPE_NAME).set("eid", i).save();
      });
    }

    private TypeIndex typeIndex() {
      return database.getSchema().getType(TYPE_NAME).getIndexesByProperties("eid").getFirst();
    }

    private LSMTreeIndex bucketIndex() {
      return (LSMTreeIndex) typeIndex().getIndexesOnBuckets()[0];
    }
  }
}
