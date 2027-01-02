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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.ImmutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.exception.PageCorruptionException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.LockManager;

import java.io.IOException;
import java.util.*;
import java.util.logging.Level;

public class LSMTreeIndexCompactor {
  private static final ThreadLocal<CompactionTestHook> COMPACTION_TEST_HOOK = new ThreadLocal<>();

  private boolean debug = false;
  // The commit lock of the mutable file while this compaction holds it, -1 otherwise (issue #12206)
  private int     lockedMutableFileId = -1;

  static void setCompactionTestHook(final CompactionTestHook hook) {
    if (hook == null)
      COMPACTION_TEST_HOOK.remove();
    else
      COMPACTION_TEST_HOOK.set(hook);
  }

  public LSMTreeIndexCompactor setDebug(final boolean debug) {
    this.debug = debug;
    return this;
  }

  public boolean compact(final LSMTreeIndex mainIndex) throws IOException, InterruptedException {
    final LSMTreeIndexMutable mutableIndex = mainIndex.getMutableIndex();

    final DatabaseInternal database = mutableIndex.getDatabase();

    final int totalPages = mutableIndex.getTotalPages();
    LogManager.instance()
        .log(mainIndex, Level.FINE, "Compacting index '%s' (pages=%d pageSize=%d threadId=%d)...", null, mutableIndex, totalPages,
            mutableIndex.getPageSize(), Thread.currentThread().threadId());

    if (totalPages < 2)
      return false;

    final long startTime = System.currentTimeMillis();

    // reclaim compacted files retired by previous full compactions once their readers are gone
    mainIndex.dropRetiredCompactedIndexes();

    // Before the commit lock below (issue #14339): the wait for the flush can last twice arcadedb.flushAllPagesTimeout, and no commit
    // writes to the compacted file, which only this compaction changes
    final LSMTreeIndexCompacted compactedIndex = mutableIndex.getSubIndex();
    if (compactedIndex != null) {
      settleOwedRollback(mainIndex, compactedIndex);
      rollbackUnpublishedPages(mainIndex, compactedIndex);
    }

    // The pages up to the last SEALED one are merged without a lock: a commit writes only into the last page of the file, a
    // sealed page never changes again, and the swap copies the pages after it under the commit lock. With no sealed page (the
    // state every swap leaves behind: the empty first page that keeps the header and the open page it carried over) the merge
    // has to take the open page, which commits are still writing into, and the swap then copies nothing. So the commit lock is
    // held from before that page is read until the swap: without it, what a commit wrote to the page in between reached
    // neither the compacted series nor the new mutable file, and went with the old file (issue #12206)
    final int lastSealedPage = findLastSealedPage(mutableIndex, totalPages);
    if (lastSealedPage < 0)
      lockMutableFile(mainIndex, mutableIndex);
    try {
      // under the lock no commit writes to the file: every page is merged, the open one included
      final int lastPageToMerge = lastSealedPage < 0 ? mutableIndex.getTotalPages() - 1 : lastSealedPage;
      return compactPages(mainIndex, mutableIndex, lastPageToMerge, startTime);
    } finally {
      releaseMutableFileLock(database);
    }
  }

  /**
   * The last page of the mutable file no commit can write to any more, or -1 when there is none. A commit writes only into
   * the last page and seals it once it is full, before it adds the next one, so every page before the last sealed one is
   * sealed too, but for the empty first page a swap leaves behind, which is never written.
   */
  private static int findLastSealedPage(final LSMTreeIndexMutable mutableIndex, final int totalPages) throws IOException {
    final DatabaseInternal database = mutableIndex.getDatabase();
    for (int pageIndex = totalPages - 1; pageIndex > -1; --pageIndex) {
      final ImmutablePage page = database.getPageManager()
          .getImmutablePage(new PageId(database, mutableIndex.getFileId(), pageIndex), mutableIndex.getPageSize(), false, false);
      // a blank page reads as not mutable: it would be taken for the last sealed page, and the open page above it would never be merged
      requireWrittenPage(mutableIndex, page);
      if (!mutableIndex.isMutable(page))
        return pageIndex;
    }
    return -1;
  }

  /**
   * Fails when {@code page} of the index reads as one nobody wrote (issue #14428). A compaction merges the pages it reads and then
   * drops them, and a page that reads as all zeros has no entries and raises no error, so merging it loses what the page held
   * for good: the records stay with no entry in the index, and the unique lookups miss keys that exist. An index file has no
   * never-written holes (see {@link LSMTreeIndexAbstract#isBlankPage}), so a blank page means the storage returned wrong bytes.
   * Refusing to go on keeps the old files, which is the only copy of what the storage still returns correctly, and tells the
   * operator at SEVERE with the file and the page number.
   * <p>
   * Costs two integer reads of a page the caller has already loaded.
   *
   * @throws PageCorruptionException when the page reads as blank
   */
  static void requireWrittenPage(final LSMTreeIndexAbstract index, final BasePage page) throws PageCorruptionException {
    if (!index.isBlankPage(page))
      return;

    final String message = String.format(
        "Refusing to compact index '%s': page %d of its file '%s' (fileId=%d) reads as blank (version=%d, valuesFreePosition=%d). "
            + "No page of an index file is ever left unwritten, so the storage returned wrong bytes for a region that held data. "
            + "Merging it would drop its entries for good, so the old files are kept and the compaction fails. "
            + "Check the storage, then rebuild the index",
        index.getName(), page.getPageId().getPageNumber(), index.getComponentFile().getFileName(), index.getFileId(),
        page.getVersion(), index.getValuesFreePosition(page));
    LogManager.instance().log(index, Level.SEVERE, message);
    throw new PageCorruptionException(message);
  }

  /**
   * The cursor of a page of the mutable file, which fails on a page that reads as blank (see {@link #requireWrittenPage}). The page
   * that is checked is the one the cursor reads: it is loaded once.
   */
  private static LSMTreeIndexUnderlyingPageCursor newCheckedPageIterator(final LSMTreeIndexMutable mutableIndex,
      final int pageNumber) throws IOException {
    final DatabaseInternal database = mutableIndex.getDatabase();
    final BasePage page = database.getTransaction()
        .getPageForAbsoluteReads(new PageId(database, mutableIndex.getFileId(), pageNumber), mutableIndex.getPageSize());
    requireWrittenPage(mutableIndex, page);
    return mutableIndex.newPageIterator(page, -1, true);
  }

  /**
   * Takes the lock commits take on the mutable file, waiting as long as a commit waits for it. The swap and the drop of the
   * replaced file ask for it on the same thread and find it held.
   *
   * @throws TimeoutException when the commits did not leave the file free in time: {@link LSMTreeIndex#compact()} leaves the
   *                          compaction to a later round
   */
  private void lockMutableFile(final LSMTreeIndex mainIndex, final LSMTreeIndexMutable mutableIndex) {
    final DatabaseInternal database = mutableIndex.getDatabase();
    final int fileId = mutableIndex.getFileId();
    final LockManager.LOCK_STATUS locked = database.getTransactionManager().tryLockFile(fileId,
        database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT), Thread.currentThread());
    if (locked == LockManager.LOCK_STATUS.NO)
      throw new TimeoutException("Cannot compact index '" + mainIndex.getName() + "': timeout locking file " + fileId);
    if (locked == LockManager.LOCK_STATUS.YES)
      lockedMutableFileId = fileId;
  }

  /**
   * Lets the commits of the index in again, as soon as the swap is in: what follows it (the retirement of the compacted file a
   * full compaction replaced) takes the lock of another file of the index, which a commit waiting for this one may already
   * hold. Idempotent.
   */
  private void releaseMutableFileLock(final DatabaseInternal database) {
    if (lockedMutableFileId < 0)
      return;
    final int fileId = lockedMutableFileId;
    lockedMutableFileId = -1;
    database.getTransactionManager().unlockFile(fileId, Thread.currentThread());
  }

  /**
   * Swaps the result of the round in, unless another thread has the database to itself (issue #14339, see
   * {@link LocalDatabase#tryLockForIndexSwap()}).
   *
   * @throws TimeoutException when it has: nothing was published, the caller undoes the round and {@link LSMTreeIndex#compact()}
   *                          schedules another one
   */
  private static LSMTreeIndexMutable swap(final LSMTreeIndex mainIndex, final int startingFromPage,
      final LSMTreeIndexCompacted compactedIndex) {
    final LocalDatabase database = (LocalDatabase) mainIndex.getMutableIndex().getDatabase().getEmbedded();
    if (!database.tryLockForIndexSwap()) {
      mainIndex.setSwapRefused();
      throw new TimeoutException("Cannot compact index '" + mainIndex.getName() + "' now: a schema change is in progress");
    }
    try {
      return mainIndex.splitIndex(startingFromPage, compactedIndex);
    } finally {
      database.unlockAfterIndexSwap();
    }
  }

  private boolean compactPages(final LSMTreeIndex mainIndex, final LSMTreeIndexMutable mutableIndex, final int lastPageToMerge,
      final long startTime) throws IOException, InterruptedException {
    final DatabaseInternal database = mutableIndex.getDatabase();
    LSMTreeIndexCompacted compactedIndex = mutableIndex.getSubIndex();

    if (compactedIndex != null && isFullCompactionDue(database, mainIndex, compactedIndex)) {
      final Boolean fullResult = compactFull(mainIndex, mutableIndex, compactedIndex, lastPageToMerge, startTime);
      if (fullResult != null)
        return fullResult;
      // the full merge could not run in a single pass (RAM bound): fall back to an incremental round
    }

    boolean createdCompactedIndex = false;
    if (compactedIndex == null) {
      // CREATE A NEW INDEX
      compactedIndex = mutableIndex.createNewForCompaction();
      mutableIndex.getDatabase().getSchema().getEmbedded().registerFile(compactedIndex);
      compactedIndex.setEntryCount(0);
      createdCompactedIndex = true;
      LogManager.instance()
          .log(mainIndex, Level.WARNING, "- Creating sub-index '%s' with fileId=%d (threadId=%d)...", null, compactedIndex,
              compactedIndex.getFileId(), Thread.currentThread().threadId());
    }

    // #4946: make a failed compaction atomic. Leaf pages are flushed eagerly during the merge with no WAL;
    // if compact() throws after some were written (root-page overflow, I/O error, interrupt), the orphans
    // sit on disk with the in-RAM page count bumped - and the NEXT successful round's
    // setCompactedTotalPages() would publish them (stale duplicates re-exposing tombstoned entries, and a
    // malformed partial series walked by positional logic). Roll the page count back on failure so the
    // orphan region is overwritten by the next round; if this call CREATED the compacted file (first
    // compaction), also drop it, or every failed first-compaction would leak a registered TEMP file.
    final int preCompactionPages = compactedIndex.getTotalPages();
    try {
      return compactInternal(mainIndex, mutableIndex, compactedIndex, lastPageToMerge);
    } catch (final Throwable e) {
      if (mainIndex.getMutableIndex() != mutableIndex)
        // Issue #12348: the swap is done, so the new mutable file already names this compacted file and its pages: rolling them
        // back (dropping the file of a first compaction) left an index whose header names a file that is gone, which every
        // later load reported as "File with id N was not found" and served without its sub-index
        throw e;
      // Drain in-flight flushes of the orphan pages FIRST: the flush path's updatePageCount would otherwise
      // race this rollback and re-raise the count right after it was reset. The wait covers the copies finishSeries superseded
      // (issue #14339): it writes the data pages of a series again synchronously while the flush thread can still be writing one
      if (mutableIndex.getDatabase().getPageManager().waitAllPagesOfDatabaseAreFlushed(mutableIndex.getDatabase()))
        compactedIndex.rollbackPageCountTo(preCompactionPages);
      else if (!createdCompactedIndex) {
        // A page of the round can still raise the count after a rollback, and the next round would start past it and publish it: the
        // rollback is owed instead, and no round appends to the file before the writes are on disk (see settleOwedRollback)
        compactedIndex.oweRollbackTo(preCompactionPages);
        LogManager.instance().log(mainIndex, Level.WARNING,
            "Index '%s': the flush made no progress for %s ms (arcadedb.flushAllPagesTimeout), the page count of '%s' is owed a rollback "
                + "to %d and the file is not compacted into again before the pages of this round are on disk",
            mainIndex.getName(), mutableIndex.getDatabase().getConfiguration().getValueAsLong(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT),
            compactedIndex.getName(), preCompactionPages);
      }
      // #5517: the rolled-back page range is reused by the next round, so a filter published for a series that lived
      // there must go with it - the new series at the same root page would otherwise be filtered by the old one's keys.
      final LSMTreeIndexBloomFilter bloomFilter = compactedIndex.getBloomFilter();
      if (bloomFilter != null)
        bloomFilter.rollbackFrom(preCompactionPages);
      if (createdCompactedIndex) {
        try {
          // The filter file was created by THIS round and describes a compacted file that is about to go: drop it too,
          // or every failed first compaction leaks one.
          if (bloomFilter != null)
            bloomFilter.dropQuietly();
          mutableIndex.getDatabase().getSchema().getEmbedded().removeFile(compactedIndex.getFileId());
          mutableIndex.getDatabase().getFileManager().dropFile(compactedIndex.getFileId());
        } catch (final Throwable cleanupError) {
          e.addSuppressed(cleanupError);
        }
      }
      throw e;
    }
  }

  /**
   * Makes the rollback a round that gave up on its wait for the flush owes the compacted file (issue #14339), once the pages that round
   * wrote are on disk: from then on none of them can raise the count again.
   *
   * @throws TimeoutException when they are still not: {@link LSMTreeIndex#compact()} leaves the compaction to a later round
   */
  private static void settleOwedRollback(final LSMTreeIndex mainIndex, final LSMTreeIndexCompacted compactedIndex) {
    if (compactedIndex.getOwedRollback() < 0)
      return;
    FailPoints.hit(FailPoints.INDEX_SETTLING_OWED_ROLLBACK);
    final DatabaseInternal database = compactedIndex.getDatabase();
    if (!database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database))
      throw new TimeoutException("Cannot compact index '" + mainIndex.getName() + "' now: the pages of a round that gave up on '"
          + compactedIndex.getName() + "' are not on disk yet");
    database.getWrappedDatabaseInstance().compactionRollsBackPagesOf(compactedIndex.getFileId(), compactedIndex.getOwedRollback());
    compactedIndex.settleOwedRollback();
  }

  /**
   * Makes the rollback a round that never ended could not make (issue #16394). A round that throws undoes itself (#4946), but the
   * rollback lives in RAM: a process killed in the middle of a round runs none, and an instance built again on the file (a restart, a
   * schema reload) takes its page count from the size of the file, with the pages of that round in it. The next round would start past
   * them and publish them: a series whose root page was never written, which every lookup then fails on, or a complete one no swap ever
   * published. The pages past the published ones are nobody's, so the count goes back and this round writes them again.
   *
   * @throws TimeoutException when a write can still raise the count again: {@link LSMTreeIndex#compact()} leaves the compaction to a
   *                          later round
   */
  private static void rollbackUnpublishedPages(final LSMTreeIndex mainIndex, final LSMTreeIndexCompacted compactedIndex)
      throws IOException {
    final int publishedPages = compactedIndex.getPagesBeforeUnpublishedOnes();
    if (publishedPages < 0)
      return;
    final DatabaseInternal database = compactedIndex.getDatabase();
    if (!database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database))
      throw new TimeoutException("Cannot compact index '" + mainIndex.getName() + "' now: the pages a round that did not end wrote to '"
          + compactedIndex.getName() + "' are not on disk yet");

    LogManager.instance().log(mainIndex, Level.WARNING,
        "Index '%s': a compaction was interrupted before it published the pages %d-%d of '%s', they are discarded and written again",
        mainIndex.getName(), publishedPages, compactedIndex.getTotalPages() - 1, compactedIndex.getName());

    database.getWrappedDatabaseInstance().compactionRollsBackPagesOf(compactedIndex.getFileId(), publishedPages);
    compactedIndex.rollbackPageCountTo(publishedPages);
    // #5517: as after a failed round, a filter of a series that lived there must not answer for the one written in its place
    final LSMTreeIndexBloomFilter bloomFilter = compactedIndex.getBloomFilter();
    if (bloomFilter != null)
      bloomFilter.rollbackFrom(publishedPages);
  }

  /**
   * A full compaction is due when the compacted sub-index holds too many series, or when the range scans have already
   * paid for the dead entries what dropping them costs (#10919). Incremental rounds keep every tombstone and the entry it
   * kills, so the dead keys of a delete-heavy index pile up until the series threshold, and every scan crossing them
   * skips them all. The skipped keys since the last full compaction are what the dead entries have cost so far, the
   * entries of the compacted sub-index what a full compaction reads on top of the incremental round it replaces: buying
   * the compaction once the rent paid equals its price keeps the total within twice the best choice made in hindsight,
   * whatever the workload. A deleted key that no scan crosses costs nothing and starts nothing.
   */
  private static boolean isFullCompactionDue(final DatabaseInternal database, final LSMTreeIndex mainIndex,
      final LSMTreeIndexCompacted compactedIndex) {
    final int threshold = database.getConfiguration().getValueAsInteger(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES);
    final int seriesCount = compactedIndex.getSeriesCount();
    if (threshold > 0 && seriesCount >= threshold)
      return true;

    final float ratio = database.getConfiguration().getValueAsFloat(GlobalConfiguration.INDEX_COMPACTION_FULL_DEAD_ENTRIES_RATIO);
    if (ratio <= 0)
      return false;

    final long deadEntriesSkipped = mainIndex.getDeadEntriesSkippedSinceFullCompaction();
    // every data page holds at least one entry: below this bound the count cannot be reached, so it is not even taken
    // (the first time it can walk the page headers of the whole file)
    if (deadEntriesSkipped < 1 || deadEntriesSkipped < ratio * (compactedIndex.getTotalPages() - seriesCount))
      return false;

    final long entries = compactedIndex.getEntryCount();
    final boolean due = deadEntriesSkipped >= ratio * entries;
    if (due)
      LogManager.instance().log(mainIndex, Level.FINE,
          "Index '%s': scans skipped %d dead keys since the last full compaction against %d compacted entries (ratio=%s): full compaction due",
          null, mainIndex.getName(), deadEntriesSkipped, entries, ratio);
    return due;
  }

  /**
   * FULL compaction: merges EVERY published series of the compacted sub-index together with the mutable
   * immutable pages into a fresh series set written to a NEW compacted file, resolves each key's tombstone
   * history and drops dead entries entirely. Incremental rounds can never do this - they see only a slice of
   * the history, so a tombstone they dropped could resurrect an entry living in an older series - and
   * therefore keep tombstones forever, letting delete-heavy workloads accumulate unbounded dead-key runs
   * (every range scan skips them) and a monotonically growing series count (every cursor construction walks
   * them).
   * <p>
   * Correctness requires the WHOLE history of a key to be resolved in one pass, so the merge never splits
   * into RAM-bound turns: a tombstone resolved-and-dropped in a later turn's series would resurrect the
   * entry emitted by an earlier turn. When the single pass does not fit the compaction RAM budget the method
   * returns null and the caller falls back to an incremental round. The memory footprint is one page per
   * input cursor: series cursors stream page by page, mutable page cursors hold one page buffer each.
   * <p>
   * On success the old compacted file is retired via {@link LSMTreeIndex#retireCompactedIndex}: series
   * cursors load pages lazily, so the physical drop is deferred until no live cursor can still read it.
   *
   * @return TRUE on success, null when the merge cannot run in a single pass (caller falls back)
   */
  private Boolean compactFull(final LSMTreeIndex mainIndex, final LSMTreeIndexMutable mutableIndex,
      final LSMTreeIndexCompacted oldCompacted, final int lastPageToMerge, final long startTime)
      throws IOException, InterruptedException {
    final DatabaseInternal database = mutableIndex.getDatabase();
    final int pageSize = mutableIndex.getPageSize();

    long indexCompactionRAM = database.getConfiguration().getValueAsLong(GlobalConfiguration.INDEX_COMPACTION_RAM_MB) * 1024 * 1024;
    final long maxUsableRAM = Runtime.getRuntime().maxMemory() * 30 / 100;
    if (indexCompactionRAM > maxUsableRAM)
      indexCompactionRAM = maxUsableRAM;

    final int seriesCount = oldCompacted.getSeriesCount();
    final long ramNeeded = (seriesCount + lastPageToMerge + 1L) * pageSize;
    if (ramNeeded > indexCompactionRAM) {
      LogManager.instance().log(mainIndex, Level.INFO,
          "Full compaction of index '%s' needs %s for a single-pass merge (%d series + %d mutable pages) but only %s are configured: falling back to incremental compaction",
          null, mainIndex.getName(), FileUtils.getSizeAsString(ramNeeded), seriesCount, lastPageToMerge + 1,
          FileUtils.getSizeAsString(indexCompactionRAM));
      return null;
    }

    LogManager.instance().log(mainIndex, Level.INFO,
        "Full compaction of index '%s' (series=%d mutablePagesToCompact=%d deadKeysSkippedByScans=%d threadId=%d)...", null,
        mainIndex.getName(), seriesCount, lastPageToMerge + 1, mainIndex.getDeadEntriesSkippedSinceFullCompaction(),
        Thread.currentThread().threadId());

    // The cursors of the mutable pages are opened first: a page that reads as blank fails the compaction (issue #14428) before a
    // series cursor is registered with the compacted file, and before any file is created
    final LSMTreeIndexUnderlyingPageCursor[] pageCursors = new LSMTreeIndexUnderlyingPageCursor[lastPageToMerge + 1];
    for (int i = 0; i <= lastPageToMerge; ++i)
      pageCursors[i] = newCheckedPageIterator(mutableIndex, i);

    // INPUT CURSORS ORDERED OLDEST -> NEWEST: the compacted series first (newIterators returns them newest
    // first, so reverse), then the mutable immutable pages (page 0 is the oldest). The per-key merge below
    // consumes contributors in array order and moves duplicates to the end, so the LAST occurrence of a RID
    // (or tombstone) in the merged sequence is its most recent operation. A series page that reads as blank fails the walk too
    final List<LSMTreeIndexUnderlyingCompactedSeriesCursor> seriesCursors = oldCompacted.newIteratorsForCompaction();
    Collections.reverse(seriesCursors);

    final int totalCursors = seriesCursors.size() + lastPageToMerge + 1;
    final LSMTreeIndexUnderlyingAbstractCursor[] iterators = new LSMTreeIndexUnderlyingAbstractCursor[totalCursors];
    for (int i = 0; i < seriesCursors.size(); ++i)
      iterators[i] = seriesCursors.get(i);
    System.arraycopy(pageCursors, 0, iterators, seriesCursors.size(), pageCursors.length);

    final byte[] keyTypes = mutableIndex.getBinaryKeyTypes();
    final Object[][] keys = new Object[totalCursors][];

    long totalKeys = 0;
    long totalValues = 0;
    long droppedKeys = 0;
    long droppedValues = 0;

    final LSMTreeIndexCompacted newCompacted = mutableIndex.createNewForCompaction();
    database.getSchema().getEmbedded().registerFile(newCompacted);

    try {
      for (int p = 0; p < totalCursors; ++p) {
        if (iterators[p].hasNext()) {
          iterators[p].next();
          keys[p] = iterators[p].getKeys();
        } else {
          iterators[p].close();
          iterators[p] = null;
          keys[p] = null;
        }
      }

      final BinaryComparator comparator = database.getSerializer().getComparator();
      final LSMTreeIndexCompactedStreamWriter streamWriter = new LSMTreeIndexCompactedStreamWriter(mainIndex, newCompacted);

      streamWriter.startSeries();

      final Set<RID> rids = new LinkedHashSet<>();
      final Set<RID> live = new LinkedHashSet<>();

      for (boolean moreItems = true; moreItems; ) {
        moreItems = false;

        Object[] minorKey = null;
        final List<Integer> minorKeyIndexes = new ArrayList<>();

        for (int p = 0; p < totalCursors; ++p) {
          if (keys[p] == null)
            continue;
          moreItems = true;
          if (minorKey == null) {
            minorKey = keys[p];
            minorKeyIndexes.add(p);
          } else {
            final int cmp = LSMTreeIndexMutable.compareKeys(comparator, keyTypes, keys[p], minorKey);
            if (cmp == 0)
              minorKeyIndexes.add(p);
            else if (cmp < 0) {
              minorKey = keys[p];
              minorKeyIndexes.clear();
              minorKeyIndexes.add(p);
            }
          }
        }

        if (!moreItems)
          break;

        // MERGE THE KEY'S FULL HISTORY, OLDEST TO NEWEST (same move-to-end discipline as the
        // incremental merge, see #4942: the last occurrence of a RID is its newest operation)
        rids.clear();
        for (int i = 0; i < minorKeyIndexes.size(); ++i) {
          final int idx = minorKeyIndexes.get(i);
          LSMTreeIndexUnderlyingAbstractCursor iter = iterators[idx];

          while (iter != null) {
            final RID[] value = iter.getValue();
            if (value != null)
              for (final RID rid : value)
                if (!rids.add(rid)) {
                  rids.remove(rid);
                  rids.add(rid);
                }

            if (iter.hasNext()) {
              iter.next();
              keys[idx] = iter.getKeys();
              if (LSMTreeIndexMutable.compareKeys(comparator, keyTypes, keys[idx], minorKey) != 0)
                break;
            } else {
              iterators[idx].close();
              iterators[idx] = null;
              keys[idx] = null;
              iter = null;
            }
          }
        }

        // RESOLVE THE HISTORY: this is the whole history of the key, so tombstones can finally be
        // APPLIED and dropped instead of carried forward. Same semantics as the read path
        // (LSMTreeIndexCursor.next()): a key-wide tombstone (-1,-1) clears everything before it, a
        // per-RID tombstone (-(bucketId+2), position) kills only its target, an insert (re)adds.
        live.clear();
        for (final RID rid : rids) {
          if (rid.getBucketId() == -1 && rid.getPosition() == -1)
            live.clear();
          else if (rid.getBucketId() < 0)
            live.remove(new RID(-rid.getBucketId() - 2, rid.getPosition()));
          else {
            live.remove(rid);
            live.add(rid);
          }
        }

        if (live.isEmpty()) {
          ++droppedKeys;
          droppedValues += rids.size();
        } else {
          streamWriter.appendBounded(minorKey, live.toArray(new RID[0]),
              LSMTreeIndexCompactedStreamWriter.DEFAULT_MAX_DATA_PAGES_PER_SERIES);
          ++totalKeys;
          totalValues += live.size();
          droppedValues += rids.size() - live.size();
        }
      }

      streamWriter.finishSeries();

      final CompactionTestHook testHook = COMPACTION_TEST_HOOK.get();
      if (testHook != null)
        testHook.afterSeriesWritten(newCompacted);

      // Issue #14462: the swap drops the source files, so the new file must be on the disk first. A failure here is before the
      // swap and drops the new file below
      mainIndex.makeCompactedFileDurable(newCompacted, 0);
      swap(mainIndex, lastPageToMerge + 1, newCompacted);
      releaseMutableFileLock(database);
      newCompacted.setEntryCount(streamWriter.getWrittenEntries());
      mainIndex.resetDeadEntriesSkippedSinceFullCompaction();

      // Register the compacted-file migration so a transaction that resolved the OLD compacted file id
      // before the swap converges transparently at commit: lockFilesInOrder re-resolves a locked-but-missing
      // file through this mapping instead of failing with a ConcurrentModificationException (the same
      // mechanism splitIndex uses for the mutable file). splitIndex just saved the schema, so the in-memory
      // mapping suffices here.
      ((LocalSchema) database.getSchema()).setMigratedFileId(oldCompacted.getFileId(), newCompacted.getFileId(), false);

    } catch (final Throwable e) {
      for (final LSMTreeIndexUnderlyingAbstractCursor iterator : iterators)
        if (iterator != null)
          iterator.close();

      if (mainIndex.getMutableIndex() != mutableIndex)
        // Issue #12348: past the swap the new mutable file names the new compacted file: dropping it would leave the index
        // naming a file that is gone
        throw e;

      // mirror the incremental failure handling (#4946): drain in-flight flushes, then drop the
      // aborted new file entirely so nothing of the failed merge survives
      database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database);
      try {
        final LSMTreeIndexBloomFilter bloomFilter = newCompacted.getBloomFilter();
        if (bloomFilter != null)
          bloomFilter.dropQuietly();
        database.getSchema().getEmbedded().removeFile(newCompacted.getFileId());
        database.getFileManager().dropFile(newCompacted.getFileId());
      } catch (final Throwable cleanupError) {
        e.addSuppressed(cleanupError);
      }
      throw e;
    }

    // the swap is published: no new cursor can reach the old file, but live ones may still read it
    // lazily - defer the physical drop until they are gone, and on an HA leader until the compaction is published too
    // (issue #11240)
    // A swap whose schema could not be saved keeps the old file: the schema on disk still reaches it through the old mutable
    database.getWrappedDatabaseInstance().runOnceCompactionIsPublished(oldCompacted.getFileId(), () -> {
      if (!mainIndex.isSwapNotPersisted())
        mainIndex.retireCompactedIndex(oldCompacted);
    });

    LogManager.instance().log(mainIndex, Level.INFO,
        "Index '%s' fully compacted in %dms (keys=%d values=%d droppedKeys=%d droppedValues=%d mergedSeries=%d newFile=%s(%d) threadId=%d)",
        null, mainIndex.getName(), System.currentTimeMillis() - startTime, totalKeys, totalValues, droppedKeys, droppedValues,
        seriesCount, newCompacted.getName(), newCompacted.getFileId(), Thread.currentThread().threadId());

    return true;
  }

  private boolean compactInternal(final LSMTreeIndex mainIndex, final LSMTreeIndexMutable mutableIndex,
      final LSMTreeIndexCompacted compactedIndex, final int lastPageToMerge) throws IOException, InterruptedException {
    final DatabaseInternal database = mutableIndex.getDatabase();
    final long startTime = System.currentTimeMillis();

    final byte[] keyTypes = mutableIndex.getBinaryKeyTypes();

    long indexCompactionRAM = database.getConfiguration().getValueAsLong(GlobalConfiguration.INDEX_COMPACTION_RAM_MB) * 1024 * 1024;

    final long maxUsableRAM = Runtime.getRuntime().maxMemory() * 30 / 100;
    if (indexCompactionRAM > maxUsableRAM) {
      LogManager.instance()
          .log(mainIndex, Level.FINE, "Configured RAM for compaction (%dMB) is more than 1/3 of the max heap (%s). Forcing to %s",
              null, indexCompactionRAM, FileUtils.getSizeAsString(Runtime.getRuntime().maxMemory()), maxUsableRAM);
      indexCompactionRAM = maxUsableRAM;
    }

    long iterations = 1;
    long totalKeys = 0;
    long totalValues = 0;
    long totalMergedKeys = 0;
    long totalMergedValues = 0;

    final LSMTreeIndexCompactedStreamWriter streamWriter = new LSMTreeIndexCompactedStreamWriter(mainIndex, compactedIndex);
    // the series of this round are appended from here on (issue #14462)
    final int firstWrittenPage = compactedIndex.getTotalPages();

    int pagesToCompact;
    int compactedPages = 0;

    if (debug) {
      System.out.println("BEFORE COMPACTING:");
      LSMTreeIndexDebugger.printIndex(mainIndex);
    }

    LogManager.instance().log(mainIndex, Level.FINE, "- Compacting pages 0-%d (threadId=%d)", null, lastPageToMerge,
        Thread.currentThread().threadId());

    for (int pageIndex = 0; pageIndex <= lastPageToMerge; ) {
      final long totalRAMNeeded = (lastPageToMerge - pageIndex + 1L) * mutableIndex.getPageSize();

      if (totalRAMNeeded > indexCompactionRAM) {
        pagesToCompact = (int) (indexCompactionRAM / mutableIndex.getPageSize());
        if (pagesToCompact < 1)
          pagesToCompact = 1;
        LogManager.instance()
            .log(mainIndex, Level.FINE, "- Creating partial index with %d pages by using %s (totalRAMNeeded=%s, threadId=%d)",
                null, pagesToCompact, FileUtils.getSizeAsString(indexCompactionRAM), FileUtils.getSizeAsString(totalRAMNeeded),
                Thread.currentThread().threadId());
      } else
        pagesToCompact = lastPageToMerge - pageIndex + 1;

      // Before the series is started: a page of the turn that reads as blank fails the compaction (issue #14428) with nothing of the
      // turn written
      final LSMTreeIndexUnderlyingPageCursor[] iterators = new LSMTreeIndexUnderlyingPageCursor[pagesToCompact];
      for (int i = 0; i < pagesToCompact; ++i)
        iterators[i] = newCheckedPageIterator(mutableIndex, pageIndex + i);

      final var rootPage = streamWriter.startSeries();

      LogManager.instance()
          .log(mainIndex, Level.FINE, "- This turn compacting %d pages using root page %s v.%d (threadId=%d)", null,
              pagesToCompact, rootPage.getPageId(),
              rootPage.getVersion(), Thread.currentThread().threadId());

      final Object[][] keys = new Object[pagesToCompact][keyTypes.length];

      for (int p = 0; p < pagesToCompact; ++p) {
        if (iterators[p].hasNext()) {
          iterators[p].next();
          keys[p] = iterators[p].getKeys();
        } else {
          iterators[p].close();
          iterators[p] = null;
          keys[p] = null;
        }
      }

      final BinarySerializer serializer = database.getSerializer();
      final BinaryComparator comparator = serializer.getComparator();

      final Set<RID> rids = new LinkedHashSet<>();

      for (boolean moreItems = true; moreItems; ++iterations) {
        moreItems = false;

        Object[] minorKey = null;
        final List<Integer> minorKeyIndexes = new ArrayList<>();

        // FIND THE MINOR KEY
        for (int p = 0; p < pagesToCompact; ++p) {
          if (minorKey == null) {
            minorKey = keys[p];
            if (minorKey != null) {
              moreItems = true;
              minorKeyIndexes.add(p);
            }
          } else {
            if (keys[p] != null) {
              moreItems = true;
              final int cmp = LSMTreeIndexMutable.compareKeys(comparator, keyTypes, keys[p], minorKey);
              if (cmp == 0) {
                minorKeyIndexes.add(p);
                ++totalMergedKeys;
              } else if (cmp < 0) {
                minorKey = keys[p];
                if (minorKey != null) {
                  minorKeyIndexes.clear();
                  minorKeyIndexes.add(p);
                }
              }
            }
          }
        }

        rids.clear();
        for (int i = 0; i < minorKeyIndexes.size(); ++i) {
          final int idx = minorKeyIndexes.get(i);
          final LSMTreeIndexUnderlyingPageCursor iter = iterators[idx];

          // BROWSE THE SAME ITERATOR TO CHECK IF NEXT VALUES HAVE THE SAME KEY
          // Termination invariant: each iteration either breaks (different key, no more
          // entries, or iter == null) or strictly advances `iter` via iter.next(). The
          // loop is therefore bounded by the number of remaining entries in the page.
          while (true) {
            if (iter == null)
              break;

            final Object[] value = iter.getValue();
            if (value != null) {
              // NOT DELETED
              for (int r = 0; r < value.length; ++r) {
                final RID rid = (RID) value[r];
                // ADD ALSO REMOVED RIDS. ONCE THE COMPACTING OF COMPACTED INDEXES (2nd LEVEL) IS DONE, REMOVED ENTRIES CAN BE REMOVED
                // #4942: pages merge oldest to newest and the reader treats the LAST position as the newest entry,
                // so a duplicate (a re-added RID after its tombstone, or a repeated tombstone) must move to the end
                // or the older occurrence keeps its position and the reader resolves the wrong winner, losing the row.
                if (!rids.add(rid)) {
                  rids.remove(rid);
                  rids.add(rid);
                }
              }

              totalMergedValues += value.length;
            }

            // CHECK IF THE NEXT ELEMENT HAS THE SAME KEY
            if (iter.hasNext()) {
              final int prevPos = iter.getCurrentPositionInPage();
              iter.next();
              assert iter.getCurrentPositionInPage() != prevPos :
                  "compactor iterator must advance position on next() to terminate";
              keys[idx] = iter.getKeys();

              if (LSMTreeIndexMutable.compareKeys(comparator, keyTypes, keys[idx], minorKey) != 0)
                break;

            } else {
              iterators[idx].close();
              iterators[idx] = null;
              keys[idx] = null;
              break;
            }
          }
        }

        if (!rids.isEmpty()) {
          final RID[] ridsArray = new RID[rids.size()];
          rids.toArray(ridsArray);

          streamWriter.appendBounded(minorKey, ridsArray,
              LSMTreeIndexCompactedStreamWriter.DEFAULT_MAX_DATA_PAGES_PER_SERIES);

          ++totalKeys;
          totalValues += rids.size();

          if (totalKeys % 1_000_000 == 0)
            LogManager.instance()
                .log(mainIndex, Level.FINE, "- Keys %d values %d - iterations %d (entriesInRootPage=%d, threadId=%d)", null,
                    totalKeys, totalValues,
                    iterations, streamWriter.getRootEntryCount(), Thread.currentThread().threadId());
        }
      }

      streamWriter.finishSeries();

      final CompactionTestHook testHook = COMPACTION_TEST_HOOK.get();
      if (testHook != null)
        testHook.afterSeriesWritten(compactedIndex);

      compactedPages += pagesToCompact;

      LogManager.instance().log(mainIndex, Level.FINE,
          "- compacted %d pages, remaining %d pages (totalKeys=%d totalValues=%d totalMergedKeys=%d totalMergedValues=%d, threadId=%d)",
          null, compactedPages,
          lastPageToMerge - compactedPages + 1, totalKeys, totalValues, totalMergedKeys, totalMergedValues,
          Thread.currentThread().threadId());

      pageIndex += pagesToCompact;
    }

    final String oldMutableFileName = mutableIndex.getName();
    final int oldMutableFileId = mutableIndex.getFileId();

    // Issue #14462: the swap drops the previous mutable file, so the series written above must be on the disk first. A failure
    // here is before the swap and rolls the round back (compactPages). The pages before the round were forced by their own
    mainIndex.makeCompactedFileDurable(compactedIndex, firstWrittenPage);
    final LSMTreeIndexMutable newIndex = swap(mainIndex, lastPageToMerge + 1, compactedIndex);
    releaseMutableFileLock(database);
    compactedIndex.addEntries(streamWriter.getWrittenEntries());

    // Formatted by the logger, only when FINE is on: an eager format allocated on every compaction, past the swap
    LogManager.instance().log(mainIndex, Level.FINE,
        "Index '%s' compacted in %dms (keys=%d values=%d mutablePages=%d immutablePages=%d iterations=%d oldLevel0File=%s(%d) newLevel0File=%s(%d) newLevel1File=%s(%d) threadId=%d)",
        null, mainIndex.getName(), System.currentTimeMillis() - startTime, totalKeys, totalValues, newIndex.getTotalPages(),
        compactedIndex.getTotalPages(), iterations, oldMutableFileName, oldMutableFileId, mainIndex.getMutableIndex().getName(),
        mainIndex.getMutableIndex().getFileId(), compactedIndex.getName(), compactedIndex.getFileId(),
        Thread.currentThread().threadId());

    if (debug) {
      System.out.println("AFTER COMPACTING:");
      LSMTreeIndexDebugger.printIndex(mainIndex);
    }

    return true;
  }

  @FunctionalInterface
  interface CompactionTestHook {
    void afterSeriesWritten(LSMTreeIndexCompacted compactedIndex) throws IOException;
  }
}
