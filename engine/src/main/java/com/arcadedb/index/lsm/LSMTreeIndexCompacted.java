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
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TrackableBinary;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.Component;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.PageCorruptionException;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;

import static com.arcadedb.database.Binary.BYTE_SERIALIZED_SIZE;
import static com.arcadedb.database.Binary.INT_SERIALIZED_SIZE;

/**
 * The first page (main page) contains the total pages under the fields "compactedPageNumberOfSeries". This is to avoid concurrent read/write while compaction.
 */
public class LSMTreeIndexCompacted extends LSMTreeIndexAbstract {
  public static final String UNIQUE_INDEX_EXT    = "uctidx";
  public static final String NOTUNIQUE_INDEX_EXT = "nuctidx";

  private static final int MAX_SERIES_CHECKED_ON_LOAD    = 2;
  private static final int MAX_PROBLEMS_REPORTED_ON_LOAD = 3;

  /**
   * What an operator is told when the load-time check finds this file sorted under a different key order. Phrased as
   * the {@code getUpgradeWarning()} contract asks: what is wrong and what it costs, not what to type - the schema
   * load appends the {@code REBUILD INDEX} command naming the logical index.
   */
  private static final String KEY_ORDER_MISMATCH_WARNING =
      "its pages are physically sorted in a different key order than the one lookups apply, which is the state an "
          + "index written before the string key order was corrected (issue #5321) is left in when its keys hold "
          + "non-ASCII characters: until it is rebuilt a lookup on it can return fewer records than a scan, or records "
          + "of unrelated keys";

  /**
   * The other verdict the check can reach: it could not read what it needed. Distinct from silence, which would say
   * the order was confirmed good - see the catch in {@link #checkKeyOrderOnLoad()}.
   */
  private static final String KEY_ORDER_UNVERIFIABLE_WARNING =
      "its physical key order could not be verified when the database opened, so it is not known whether it matches "
          + "the order lookups apply; run CHECK DATABASE for the full answer, or rebuild it to make the order correct "
          + "by construction";

  /**
   * Whether the check has COMPLETED for this instance - not merely been attempted. It suppresses a re-run on every
   * schema change that reloads the index, but a run that threw leaves it false on purpose so the next load tries
   * again rather than latching a transient I/O failure into permanent advice (see {@link #checkKeyOrderOnLoad()}).
   */
  private volatile boolean keyOrderCheckedOnLoad = false;

  /** Set by {@link #checkKeyOrderOnLoad()} when the check found a mismatch, null otherwise. See {@link #getKeyOrderMismatch()}. */
  private volatile String keyOrderMismatch = null;

  /**
   * The live {@link LSMTreeIndexUnderlyingCompactedSeriesCursor}s over this file, one entry per open cursor. Series
   * cursors load their pages LAZILY (page by page as the scan advances), so unlike the mutable-page cursors - which
   * grab every page buffer eagerly at construction - they cannot survive their file being dropped. A full compaction
   * that replaces this file must therefore defer the physical drop until this set drains (see LSMTreeIndex's
   * retired-file handling).
   * <p>
   * <b>#5662.</b> The entries are WEAK references to a token the cursor owns, not a plain counter, so that a cursor
   * abandoned without {@code close()} stops pinning the file once the GC collects it. It used to be a counter, which
   * made every missed {@code close()} permanent: the retired file stayed undroppable for the lifetime of the database
   * with nothing left that could ever release it, and nothing to say so. {@link #purgeCollectedCursors()} now reports
   * each one, because a leak that repairs itself is still a leak worth a line in the log.
   */
  private final Set<WeakReference<Object>> activeCursors = ConcurrentHashMap.newKeySet();

  /**
   * Per-series bloom filters over this file (#5517), or null when the file has none - because the feature is off, the
   * file predates it, or a compaction could not write one. Volatile: a compaction publishes it while lookups read it.
   */
  private volatile LSMTreeIndexBloomFilter bloomFilter = null;

  /**
   * Whether lookups CONSULT the filters, captured from the configured rate when the index is loaded. Separate from
   * {@link #bloomFilter} being present: the component is always adopted so a compaction can publish into the file the
   * index already owns, even when reads are turned off.
   */
  private volatile boolean bloomFilterEnabled = true;

  /**
   * Entries (one per key, per data page a key's values span) of the PUBLISHED series, or -1 while unknown: what a full
   * compaction has to read on top of the incremental round it replaces (#10919). Kept up to date by the compactions
   * that write this file and counted from the page headers the first time it is asked for otherwise (a file loaded
   * from disk, or filled by the bulk loader). Only the compaction of the owning index writes it, and only after the
   * series it accounts for are published, so a failed round never reaches it. It only times the full compaction: a
   * count that drifted could make one start early or late, never lose an entry.
   */
  private volatile long entryCount = -1;

  /**
   * The page count a failed compaction round was rolled back from ({@link #rollbackPageCountTo}), 0 when none was. The pages
   * below it and from the rolled-back count on are in the file at the version that round wrote, and the next round writes them
   * again: a new image of one of them takes that version over, or the write is refused as a concurrent modification, and so
   * is every later round (issue #14462). Only the compaction of the owning index writes it.
   */
  private volatile int rolledBackPagesHorizon = 0;

  /**
   * The page count a failed round could not roll back to, -1 when none is owed (issue #14339): its wait for the flush gave up, so a
   * page of that round can still reach the file and raise the count again, and the next round would start past it and publish it.
   * Settled by the next round once those writes are on disk ({@link #settleOwedRollback}). Only the compaction of the owning index
   * writes it.
   */
  private volatile int owedRollbackTo = -1;

  /**
   * Scratch buffer for the bloom key hash, one per THREAD and shared by every index - deliberately static.
   * <p>
   * A per-instance ThreadLocal would leave one Binary pinned in every worker thread's map for every compacted index
   * object ever created, and a full compaction creates a new one each time: the classic ThreadLocal residue, unbounded
   * across indexes and threads. One buffer per thread is enough because it is filled and consumed inside a single
   * {@link #bloomHashOfKey} call, which calls nothing that could re-enter it.
   */
  private static final ThreadLocal<Binary> BLOOM_KEY_BUFFER = ThreadLocal.withInitial(Binary::new);

  /**
   * Series a bloom filter spared this file from reading - what the feature is worth, in the only unit that matters -
   * and series still read after a probe, because the key was there or the filter returned a false positive.
   * <p>
   * {@link LongAdder} rather than {@code AtomicLong}: these are bumped once per series per lookup, and a bulk load
   * runs that concurrently across every thread it has. A single contended cache line is not something to add to the
   * path whose cost this feature exists to remove; reads are diagnostics and can afford the sum.
   */
  private final LongAdder bloomSkippedSeries = new LongAdder();
  private final LongAdder bloomProbedSeries  = new LongAdder();

  /**
   * Called at cloning time.
   */
  public LSMTreeIndexCompacted(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath,
      final Type[] keyTypes, final byte[] storageKeyTypes, final int pageSize, final NULL_STRATEGY nullStrategy) throws IOException {
    super(mainIndex, database, name, unique, filePath, unique ? UNIQUE_INDEX_EXT : NOTUNIQUE_INDEX_EXT, keyTypes, storageKeyTypes,
        pageSize, LSMTreeIndexMutable.CURRENT_VERSION, nullStrategy);
  }

  /**
   * Called at load time (1st page only).
   */
  protected LSMTreeIndexCompacted(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath,
      final int id, final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
    super(mainIndex, database, name, unique, filePath, id, mode, pageSize, version);
  }

  /**
   * The live entries of the key in the compacted series. A key no page holds answers with the immutable
   * {@link Collections#emptySet()} (issue #13243): callers must not modify the returned set.
   */
  public Set<IndexCursorEntry> get(final Object[] keys, final int limit) {
    checkForNulls(keys);

    final Object[] convertedKeys = convertKeys(keys, binaryKeyTypes);
    if (convertedKeys == null && nullStrategy == NULL_STRATEGY.SKIP)
      return Collections.emptySet();

    try {
      final EntryCollector sink = resultSetSink(keys, convertedKeys, limit);

      // SEARCH IN COMPACTED INDEX
      searchInCompactedIndex(convertedKeys, sink);

      return sink.entries();

    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot lookup key '" + Arrays.toString(keys) + "' in index '" + componentName + "'", e);
    }
  }

  public List<MutablePage> appendDuringCompaction(final Binary keyValueContent, MutablePage currentPage,
      final TrackableBinary currentPageBuffer, final AtomicInteger compactedPageNumberOfSeries, final Object[] keys,
      final RID[] rids)
      throws IOException, InterruptedException {
    if (keys == null)
      throw new IllegalArgumentException("Keys parameter is null");

    return appendDuringCompactionConverted(keyValueContent, currentPage, currentPageBuffer, compactedPageNumberOfSeries,
        keys, convertKeysForCompaction(keys), rids);
  }

  List<MutablePage> appendDuringCompactionConverted(final Binary keyValueContent, MutablePage currentPage,
      final TrackableBinary currentPageBuffer, final AtomicInteger compactedPageNumberOfSeries, final Object[] keys,
      final Object[] convertedKeys, final RID[] rids)
      throws IOException, InterruptedException {
    final List<MutablePage> newPages = new ArrayList<>();

    TrackableBinary pageBuffer = currentPageBuffer;

    // True when this key starts on a page already holding the PREVIOUS key's values (a continuation page). If this key then
    // overflows, its first values would remain on that shared page, whose root entry is keyed by the previous key. The root
    // index is positional (one entry per leaf page) and cannot index a single page under two keys, so those values would be
    // unreachable on read. To avoid it we force an overflowing key to start on a fresh page it fully owns.
    final boolean startedOnContinuation = currentPage != null && getCount(currentPage) > 0;

    if (currentPage == null) {
      // CREATE A NEW PAGE
      currentPage = createNewPage(compactedPageNumberOfSeries.getAndIncrement());
      newPages.add(currentPage);
      pageBuffer = currentPage.getTrackable();
    }

    int count = getCount(currentPage);

    int pageNum = currentPage.getPageId().getPageNumber();

    int keyValueFreePosition = getValuesFreePosition(currentPage);
    int freeSpaceInPage = keyValueFreePosition - (getHeaderSize(pageNum) + (count * INT_SERIALIZED_SIZE) + INT_SERIALIZED_SIZE);

    RID[] values = rids;
    boolean firstIteration = true;

    // REPEAT TO WRITE ALL THE RIDS (SPLIT THEM IF THEY DON'T FIT IN THE CURRENT PAGE)
    // Termination invariant: each iteration either breaks (all values written) or
    // strictly shrinks `values` via Arrays.copyOfRange(values, writtenValues, values.length)
    // where writtenValues > 0 (when 0, writeEntryMultipleValues throws/returns 0 for a
    // single value that doesn't fit and we restart on a fresh page). The loop therefore
    // runs at most O(rids.length) times.
    do {
      int writtenValues = writeEntryMultipleValues(keyValueContent, convertedKeys, values, freeSpaceInPage,
          currentPage.getMaxContentSize() - getHeaderSize(pageNum), currentPage.getPageId());

      // Move this key to a fresh page when either: (a) no value fits in the current page, or (b) it is the first iteration, the
      // current page is a continuation page already holding the previous key's values, and this key would only partially fit
      // (split). The positional root index cannot index one leaf page under two keys, so a key must not start on a page it then
      // overflows from. Note no bytes are orphaned: this key's serialized entry currently lives only in the scratch buffer
      // (keyValueContent) and is committed to the page by putByteArray() further below - it has NOT been written to the
      // continuation page, which is therefore flushed cleanly with just the previous keys' entries.
      if (writtenValues == 0 || (firstIteration && startedOnContinuation && writtenValues < values.length)) {
        // CREATE A NEW PAGE AND FLUSH TO THE DATABASE THE CURRENT ONE (NO WAL)
        database.getPageManager().updatePageVersion(currentPage, true);
        database.getPageManager().writePages(List.of(currentPage), true);

        currentPage = createNewPage(compactedPageNumberOfSeries.getAndIncrement());

        newPages.add(currentPage);

        pageBuffer = currentPage.getTrackable();
        pageNum = currentPage.getPageId().getPageNumber();
        count = 0;
        keyValueFreePosition = currentPage.getMaxContentSize();

        // WRITE THE KEY/VALUE CONTENT ON THE NEW PAGE. writeEntryMultipleValues clears keyValueContent at the start of its own
        // loop, so this retry re-serializes the key/values from scratch into a clean buffer - the partial content from the call
        // above is discarded, not appended.
        freeSpaceInPage = keyValueFreePosition - (getHeaderSize(pageNum) + INT_SERIALIZED_SIZE);
        writtenValues = writeEntryMultipleValues(keyValueContent, convertedKeys, values, freeSpaceInPage,
            currentPage.getMaxContentSize() - getHeaderSize(pageNum), currentPage.getPageId());
      }

      firstIteration = false;

      keyValueFreePosition -= keyValueContent.size();

      // WRITE KEY/VALUE PAIR CONTENT
      pageBuffer.putByteArray(keyValueFreePosition, keyValueContent.getContent(), keyValueContent.getContentBeginOffset(),
          keyValueContent.size());

      final int startPos = getHeaderSize(pageNum) + (count * INT_SERIALIZED_SIZE);
      pageBuffer.putInt(startPos, keyValueFreePosition);

      setCount(currentPage, count + 1);
      setValuesFreePosition(currentPage, keyValueFreePosition);

      if (writtenValues < values.length) {
        // NOT ALL THE VALUES HAVE BEEN WRITTEN, SPLIT THEM
        LogManager.instance().log(this, Level.FINE,
            "Splitting key values. Total values=%d, written values=%d in page %s",
            values.length, writtenValues, currentPage.getPageId());

        final int prevLen = values.length;
        values = Arrays.copyOfRange(values, writtenValues, values.length);
        assert values.length < prevLen : "compacted writeNewPages must shrink values each iteration to terminate";

        // NO SPACE LEFT, CREATE A NEW PAGE AND FLUSH TO THE DATABASE THE CURRENT ONE (NO WAL)
        database.getPageManager().updatePageVersion(currentPage, true);
        database.getPageManager().writePages(List.of(currentPage), true);

        currentPage = createNewPage(compactedPageNumberOfSeries.getAndIncrement());

        newPages.add(currentPage);

        pageBuffer = currentPage.getTrackable();
        pageNum = currentPage.getPageId().getPageNumber();
        count = 0;
        keyValueFreePosition = currentPage.getMaxContentSize();
        freeSpaceInPage = keyValueFreePosition - (getHeaderSize(pageNum) + INT_SERIALIZED_SIZE);

      } else
        // ALL THE VALUES HAVE BEEN WRITTEN
        break;

    } while (true);

    return newPages;
  }

  int availableSpaceForEntries(final MutablePage page) {
    final int count = getCount(page);
    return getValuesFreePosition(page)
        - (getHeaderSize(page.getPageId().getPageNumber()) + count * INT_SERIALIZED_SIZE);
  }

  int requiredSpaceForEntry(final MutablePage page, final Object[] keys, final RID[] rids) {
    return requiredSpaceForEntry(new Binary(), page, keys, convertKeysForCompaction(keys), rids);
  }

  int requiredSpaceForEntry(final Binary scratch, final MutablePage page, final Object[] keys,
      final Object[] convertedKeys, final RID[] rids) {
    final int pageNumber = page.getPageId().getPageNumber();
    final int pageUsableSpace = page.getMaxContentSize() - getHeaderSize(pageNumber);
    final int written = writeEntryMultipleValues(scratch, convertedKeys, rids, pageUsableSpace, pageUsableSpace,
        page.getPageId());
    if (written != rids.length)
      throw new IndexException("Key/value group for " + Arrays.toString(keys) + " does not fit in one compacted page");
    return INT_SERIALIZED_SIZE + scratch.size();
  }

  boolean canAppendWholeEntry(final MutablePage page, final Object[] keys, final RID[] rids) {
    return requiredSpaceForEntry(page, keys, rids) <= availableSpaceForEntries(page);
  }

  int valuesFittingInEmptyLeaf(final MutablePage referencePage, final Object[] keys, final RID[] rids) {
    return valuesFittingInEmptyLeaf(new Binary(), referencePage, keys, convertKeysForCompaction(keys), rids);
  }

  int valuesFittingInEmptyLeaf(final Binary scratch, final MutablePage referencePage, final Object[] keys,
      final Object[] convertedKeys, final RID[] rids) {
    final int pageUsableSpace = referencePage.getMaxContentSize() - getHeaderSize(1);
    final int written = writeEntryMultipleValues(scratch, convertedKeys, rids,
        pageUsableSpace - INT_SERIALIZED_SIZE, pageUsableSpace, referencePage.getPageId());
    if (written < 1)
      throw new IndexException(
          "Key/value group for " + Arrays.toString(keys) + " does not fit in an empty compacted leaf page");
    return written;
  }

  int requiredSpaceForSerializedEntry(final Binary serializedEntry) {
    return INT_SERIALIZED_SIZE + serializedEntry.size();
  }

  Object[] convertKeysForCompaction(final Object[] keys) {
    return convertKeys(keys, binaryKeyTypes);
  }

  protected LookupResult compareKey(final Binary currentPageBuffer, final int startIndexArray, final Object[] convertedKeys,
      final int mid, final int count,
      final int purpose) {

    final int result = compareKey(currentPageBuffer, startIndexArray, convertedKeys, mid, count);

    if (result > 0)
      return HIGHER;
    else if (result < 0)
      return LOWER;

    if (purpose == 0) {
      // EXISTS
      currentPageBuffer.position(currentPageBuffer.getInt(startIndexArray + (mid * INT_SERIALIZED_SIZE)));
      final int keySerializedSize = getSerializedKeySize(currentPageBuffer, convertedKeys.length);

      return new LookupResult(true, false, mid,
          new int[] { currentPageBuffer.getInt(startIndexArray + (mid * INT_SERIALIZED_SIZE)) + keySerializedSize });
    } else if (purpose == 1) {
      // RETRIEVE

      currentPageBuffer.position(currentPageBuffer.getInt(startIndexArray + (mid * INT_SERIALIZED_SIZE)));
      final int keySerializedSize = getSerializedKeySize(currentPageBuffer, convertedKeys.length);

      // RETRIEVE ALL THE RESULTS
      final int firstKeyPos = findFirstEntryOfSameKey(currentPageBuffer, convertedKeys, startIndexArray, mid);
      final int lastKeyPos = findLastEntryOfSameKey(count, currentPageBuffer, convertedKeys, startIndexArray, mid);

      final int[] positionsArray = valuePositionsOfRun(currentPageBuffer, startIndexArray, convertedKeys.length, firstKeyPos, lastKeyPos, mid,
          keySerializedSize);

      return new LookupResult(true, false, lastKeyPos, positionsArray);
    }

    // ITERATOR (purpose 2/3): `mid` is an arbitrary position inside the run of entries that compare equal to the search
    // key - wherever the binary search happened to converge. Walking that to the run's boundary in the scan direction
    // is what keeps a descending partial-key scan (composite-index prefix match, #6592) from starting below the
    // matching group and silently skipping the very rows ORDER BY ... DESC has to return first; it now happens once,
    // for full and partial keys alike, in LSMTreeIndexAbstract.seekRunBoundary() (#7611).

    // TODO: SET CORRECT VALUE POSITION FOR PARTIAL KEYS
    return new LookupResult(true, false, mid, new int[] { currentPageBuffer.position() });
  }

  protected MutablePage createNewPage(final int compactedPageNumberOfSeries) {
    // NEW FILE, CREATE HEADER PAGE
    final int txPageCounter = getTotalPages();

    final PageId pageId = new PageId(database, getFileId(), txPageCounter);
    final MutablePage currentPage;
    if (txPageCounter < rolledBackPagesHorizon)
      // a page a rolled-back round wrote: written again over the version that round left, or it is refused (issue #14462)
      try {
        currentPage = new MutablePage(pageId, pageSize, database.getPageManager().getMostRecentVersionOfPage(pageId, pageSize));
      } catch (final IOException e) {
        throw new IndexException("Error on reusing page " + pageId + " of compacted index '" + getName() + "'", e);
      }
    else
      currentPage = new MutablePage(pageId, pageSize);

    int pos = 0;
    pos += currentPage.writeInt(pos, currentPage.getMaxContentSize());
    pos += currentPage.writeInt(pos, 0); // ENTRIES COUNT
    pos += currentPage.writeByte(pos, (byte) 0); // IMMUTABLE PAGE
    pos += currentPage.writeInt(pos, compactedPageNumberOfSeries); // COMPACTED PAGE NUMBER OF SERIES

    if (txPageCounter == 0) {
      pos += currentPage.writeInt(pos, -1); // SUB-INDEX FILE ID

      // The STORAGE types, for the same reason as in LSMTreeIndexMutable.createNewPage: this is the encoding the
      // entries on this page actually use.
      currentPage.writeByte(pos++, (byte) storageKeyTypes.length);
      for (int i = 0; i < storageKeyTypes.length; ++i)
        currentPage.writeByte(pos++, storageKeyTypes[i]);
    }

    updatePageCount(txPageCounter + 1);

    return currentPage;
  }

  public List<LSMTreeIndexUnderlyingCompactedSeriesCursor> newIterators(final boolean ascendingOrder, final Object[] fromKeys,
      final Object[] toKeys)
      throws IOException {
    return seriesIterators(ascendingOrder, fromKeys, false);
  }

  /**
   * The cursors of every series of the file, ascending, for a full compaction: a page of the file that reads as blank fails the
   * walk instead of being skipped as an empty page, because the compaction rewrites what the cursors return and drops the series,
   * so the entries of that page would be lost for good (issue #14428). The pages that decide which pages are walked are checked
   * too: the header (a blank one reads as "no series", and the compaction would drop them all) and the last page of each series
   * (a blank one reads as "no page of a series" and is skipped, with the series it closes). The root page of a series is not read
   * by this walk, and the compaction writes a new one, so a blank root fails nothing here.
   */
  List<LSMTreeIndexUnderlyingCompactedSeriesCursor> newIteratorsForCompaction() throws IOException {
    return seriesIterators(true, null, true);
  }

  private List<LSMTreeIndexUnderlyingCompactedSeriesCursor> seriesIterators(final boolean ascendingOrder, final Object[] fromKeys,
      final boolean requireWrittenPages) throws IOException {
    final BasePage mainPage = getHeaderPage();
    if (requireWrittenPages)
      LSMTreeIndexCompactor.requireWrittenPage(this, mainPage);
    final int mainPageCount = getCompactedPageNumberOfSeries(mainPage);

    final int totalPages = getTotalPages();

    if (mainPageCount == 0) {
      // NO SERIES. A REBUILD IN PLACE OF AN INDEX WHOSE BUCKET HOLDS NO RECORD (InPlaceIndexRebuild) ATTACHES A COMPACTED FILE OF
      // ONLY ITS MAIN PAGE, WHICH IS EMPTY BY DESIGN. ANYTHING LARGER SHOULD NEVER HAPPEN
      if (totalPages > 1)
        LogManager.instance()
            .log(this, Level.WARNING, "Compacted index '%s' main page 0 has totalPages=%d", null, getName(), totalPages);
      return Collections.emptyList();
    }

    final int effectivePageCount;
    if (mainPageCount > totalPages) {
      // Header page count is ahead of physical pages - this can happen after an unclean shutdown
      // where async-flushed compaction pages did not all reach disk before the header was updated.
      // Serve what is physically present rather than returning empty.
      LogManager.instance()
          .log(this, Level.WARNING,
              "Compacted index '%s' main page 0 has an invalid pageNumber=%d totalPages=%d; serving %d available pages (some entries may be missing due to an unclean shutdown)",
              null, getName(), mainPageCount, totalPages, totalPages);
      effectivePageCount = totalPages;
    } else {
      effectivePageCount = mainPageCount;
    }

    final List<LSMTreeIndexUnderlyingCompactedSeriesCursor> iterators = new ArrayList<>();

    for (int rootPageNumber = effectivePageCount - 1; rootPageNumber > 0; ) {
      final BasePage lastPage = database.getTransaction().getPage(new PageId(database, file.getFileId(), rootPageNumber), pageSize);
      if (requireWrittenPages)
        LSMTreeIndexCompactor.requireWrittenPage(this, lastPage);

      final int rootPageCount = getCompactedPageNumberOfSeries(lastPage);

      if (rootPageCount == 0) {
        // EMPTY ROOT PAGE, GET THE PREVIOUS ONE. THIS SHOULD NEVER HAPPEN
        rootPageNumber--;
        continue;
      }

      rootPageNumber -= rootPageCount;

      final PageId pageId = new PageId(database, file.getFileId(), rootPageNumber);
      final BasePage rootPage = database.getTransaction().getPage(pageId, pageSize);

      if (pageId.getPageNumber() > 0) {
        final int rootPageId = getCompactedPageNumberOfSeries(rootPage);
        if (rootPageId != 0) {
          // COMPACTED PAGE NUMBER IS NOT 0. THIS SHOULD NEVER HAPPEN
          LogManager.instance()
              .log(this, Level.WARNING, "Compacted index '%s' root page %s has an invalid pageNumber=%d", null, getName(), pageId,
                  rootPageId);
          return Collections.emptyList();
        }
      }

      LSMTreeIndexUnderlyingCompactedSeriesCursor iterator = null;

      // Each series stores its root first, followed by rootPageCount data pages. DESC must start on the last data page,
      // not one page beyond it (which may be the next series' root page).
      final int startingPageNumber = rootPageNumber + (ascendingOrder ? 1 : rootPageCount);
      final int lastPageNumber = rootPageNumber + (ascendingOrder ? rootPageCount : 1);

      if (fromKeys != null) {
        final Binary rootPageBuffer = new Binary(rootPage.slice());

        // Use purpose=2/3 (ascending/descending iterator) instead of 1 (retrieve) for root page lookups when
        // keys are partial (fewer components than the composite index defines). Purpose=1 rejects
        // partial keys with "key is composed of N items, while the index defined M items".
        // Purpose=2/3 allows partial key comparison, which correctly matches by prefix, and - like the data-page
        // lookup in searchInCurrentPage() below - must follow the scan direction: LSMTreeIndexAbstract.seekRunBoundary()
        // resolves an ambiguous binary-search landing point to the FIRST entry of a same-prefix run for purpose=2 and
        // the LAST entry for purpose=3. Using purpose=2 unconditionally made a descending scan's
        // root-page probe always land on the series' FIRST (lowest-keyed) data page instead of its LAST
        // (highest-keyed) one whenever a composite-index prefix match spanned multiple data pages within one
        // compacted series, so the scan started too low and silently dropped whole series/pages (#6694).
        // For full keys, keep purpose=1 to preserve exact boundary behavior for descending ranges and the shared-leaf
        // (multi-page duplicate) positioning, both of which depend on purpose=1's value-run result.
        final int fromPurpose = fromKeys.length < binaryKeyTypes.length ? (ascendingOrder ? 2 : 3) : 1;
        final LookupResult resultInRootPage = lookupInPage(rootPageNumber, rootPageCount + 1, rootPageBuffer, fromKeys,
            fromPurpose);
        if (!resultInRootPage.outside)
          iterator = searchInCurrentPage(ascendingOrder, fromKeys, rootPageNumber, rootPageCount, rootPage, lastPageNumber,
              resultInRootPage, fromPurpose, requireWrittenPages);
        else if (ascendingOrder == (resultInRootPage.keyIndex == 0))
          // fromKeys is OUTSIDE this series' key range and the series sits on the scanned side of fromKeys, so the whole
          // series belongs to the result: emit a full-series cursor. keyIndex==0 means fromKeys is below the series
          // (LOWER); a non-zero keyIndex means it is above (HIGHER). Ascending keeps series above the (lower) fromKeys
          // bound; descending keeps series below the (upper) fromKeys bound. The opposite (far) bound is enforced by
          // LSMTreeIndexCursor's toKeys termination. Without this, a series lying wholly inside [fromKeys, toKeys] -
          // containing neither endpoint - produced no cursor and every interior series was silently dropped (#5214).
          iterator = new LSMTreeIndexUnderlyingCompactedSeriesCursor(this, startingPageNumber, lastPageNumber, storageKeyTypes,
              ascendingOrder, -1, requireWrittenPages);
      } else
        iterator = new LSMTreeIndexUnderlyingCompactedSeriesCursor(this, startingPageNumber, lastPageNumber, storageKeyTypes,
            ascendingOrder, -1, requireWrittenPages);

      if (iterator != null)
        iterators.add(iterator);

      --rootPageNumber;
    }

    return iterators;
  }

  /**
   * Turns the root-page probe of one compacted series into the series cursor that starts the scan at the right data
   * page and position.
   *
   * @param rootPurpose the {@code purpose} {@link #newIterators} used for the ROOT-page {@code lookupInPage} above.
   *                    It decides how {@code resultInRootPage.keyIndex} has to be read when the probe did not land on
   *                    an exact match: purposes 1 and 2 return the INSERTION POINT (the first root entry ABOVE the
   *                    search key), while purpose 3 returns the entry AT OR BELOW it. See the not-found branch below.
   */
  private LSMTreeIndexUnderlyingCompactedSeriesCursor searchInCurrentPage(boolean ascendingOrder, Object[] convertedFromKeys,
      int rootPageNumber,
      int rootPageCount, BasePage rootPage, int lastPageNumber, LookupResult resultInRootPage, final int rootPurpose,
      final boolean requireWrittenPages) throws IOException {
    LSMTreeIndexUnderlyingCompactedSeriesCursor iterator = null;
    if (!resultInRootPage.outside) {
      // IT'S IN THE PAGE RANGE
      int pageInSeries = resultInRootPage.keyIndex;

      if (rootPurpose == 3) {
        // DESCENDING PARTIAL (composite-index prefix) KEY. A root page holds the MINIMUM key of each of its
        // rootPageCount data pages, followed by one trailing sentinel entry carrying the series' MAXIMUM key - so
        // root entry i addresses data page i, and only the sentinel (index rootPageCount) has no page of its own.
        // Unlike purposes 1 and 2, purpose=3's binary search returns the entry AT OR BELOW the search key (see
        // LSMTreeIndexAbstract#lookupInPage: purpose 3 returns `high`, the others `low`), and the page whose minimum
        // key is at or below the search key IS the page that can hold it. Stepping back a page here - which is what
        // the shared not-found branch below does, correctly, for an insertion point - started the descending scan on
        // a data page entirely BELOW the matching group, so the group was never visited and the series contributed
        // NOTHING: an `ORDER BY <trailing property> DESC` over a composite-index prefix silently returned zero rows
        // once the index had been compacted, while the same query ASC returned them all (#6592). The only adjustment
        // needed is mapping the sentinel back onto the last real data page.
        if (pageInSeries >= rootPageCount)
          pageInSeries = rootPageCount - 1;
      } else if (resultInRootPage.found) {
        if (ascendingOrder && !(unique && convertedFromKeys.length == binaryKeyTypes.length)) {
          // Start at the first matching leaf plus its possible shared predecessor. Legacy files can contain a key that began
          // on its predecessor and then overflowed; the bounded writer can also place a complete leading RID chunk there
          // before later chunks move to matching leaves. A non-matching predecessor advances to the next page below. A unique
          // index is exempt only for a FULL key: that key holds one value and cannot span leaves. A PARTIAL key (a prefix of
          // a composite key) matches a run of distinct keys, which starts on the predecessor leaf whenever the leaf boundary
          // falls inside the run: the root holds each leaf's MINIMUM key, so the first root entry matching the prefix names
          // the first leaf that STARTS inside the run, not the leaf the run starts on (#8806).
          final int firstMatchingRootEntry = resultInRootPage.valueBeginPositions != null
              ? resultInRootPage.keyIndex - resultInRootPage.valueBeginPositions.length + 1
              : resultInRootPage.keyIndex;
          pageInSeries = Math.max(0, firstMatchingRootEntry - 1);
        } else if (pageInSeries >= rootPageCount)
          // LAST ITEM + FOUND = IT'S THE LAST ELEMENT OF THE LAST PAGE
          --pageInSeries;
      } else
        // NOT FOUND: lookupInPage() RETURNED THE INSERTION POINT (THE FIRST ROOT ENTRY ABOVE THE SEARCH KEY), SO THE
        // PAGE THAT CAN HOLD THE KEY IS THE PREVIOUS ONE
        --pageInSeries;

      // Clamp to valid range: pageInSeries can become -1 when the search key is before all entries
      // in this series (e.g., when using iterator purpose for partial key lookups on composite indexes).
      // In this case, start from the first data page.
      if (pageInSeries < 0)
        pageInSeries = 0;

      final int firstPageNumber = rootPageNumber + 1 + pageInSeries;

      final BasePage firstPage = database.getTransaction()
          .getPage(new PageId(database, rootPage.getPageId().getFileId(), firstPageNumber), pageSize);
      final Binary firstPageBuffer = new Binary(firstPage.slice());

      final LookupResult result = lookupInPage(firstPageNumber, getCount(firstPage), firstPageBuffer, convertedFromKeys,
          ascendingOrder ? 2 : 3);

      int posInPage;

      int startingPageNumber;
      if (result.outside) {
        // lookupInPage()'s purpose=2/3 boundary handling is asymmetric (see LSMTreeIndexAbstract#lookupInPage): an
        // ascending search only ever reports "outside" when the whole page sorts BELOW the search key (the
        // "HIGHER than last" branch - purpose=2 has no special case there), so the next (higher-keyed) page is the
        // right place to keep looking. A descending search only ever reports "outside" when the whole page sorts
        // ABOVE the search key (the "LOWER than first" branch - purpose=3's special case is the "HIGHER than last"
        // one instead), so it is the PREVIOUS (lower-keyed) page that can still hold the match, not the next one.
        // Stepping +1 unconditionally here used to walk a descending partial-key (composite-index prefix) scan
        // straight into an unrelated, higher-keyed page - possibly the next series' root page or another series
        // entirely - and return whatever it found there as if it matched the search key (#6592 follow-up).
        if (ascendingOrder) {
          // STARTS FROM THE BEGINNING OF THE NEXT PAGE
          startingPageNumber = firstPageNumber + 1;
        } else
          // STARTS FROM THE END OF THE PREVIOUS PAGE. If firstPageNumber was already this series' first data page,
          // this lands below lastPageNumber and loadNextNonEmptyPage()'s loop simply does not run - the series
          // correctly contributes no cursor rather than reading into the previous series' pages.
          startingPageNumber = firstPageNumber - 1;
        posInPage = -1;
      } else {
        startingPageNumber = firstPageNumber;
        posInPage = result.keyIndex;
        if (ascendingOrder) {
          // A binary search may land in the middle of a repeated-key run - which matters when a bounded write starts a
          // high-cardinality key on its predecessor leaf, because starting at the middle drops the earlier RID chunks on
          // that leaf. lookupInPage() has already moved an ascending landing point to the first entry of the run
          // (LSMTreeIndexAbstract.seekRunBoundary(), #7611), so all that is left here is to position immediately BEFORE
          // it: the series cursor advances before reading, and then emits the complete run.
          --posInPage;
        } else
          ++posInPage;
      }

      iterator = new LSMTreeIndexUnderlyingCompactedSeriesCursor(this, startingPageNumber, lastPageNumber, storageKeyTypes,
          ascendingOrder, posInPage, requireWrittenPages);
    }
    return iterator;
  }

  protected void searchInCompactedIndex(final Object[] convertedKeys, final KeyLookupSink sink) throws IOException {
    // ONE LOOKUP OF THE TRANSACTION OF THE THREAD, NOT ONE PER PAGE
    final TransactionContext transaction = database.getTransaction();

    // JUMP TO ROOT PAGES BEFORE LOADING THE PAGE WITH THE KEY/VALUES
    final BasePage mainPage = getHeaderPage();
    final int mainPageCount = getCompactedPageNumberOfSeries(mainPage);

    final int totalPages = getTotalPages();

    if (mainPageCount == 0) {
      // NO SERIES. A REBUILD IN PLACE OF AN INDEX WHOSE BUCKET HOLDS NO RECORD (InPlaceIndexRebuild) ATTACHES A COMPACTED FILE OF
      // ONLY ITS MAIN PAGE, WHICH IS EMPTY BY DESIGN. ANYTHING LARGER SHOULD NEVER HAPPEN
      if (totalPages > 1)
        LogManager.instance()
            .log(this, Level.WARNING, "Compacted index '%s' main page 0 has totalPages=%d", null, getName(), totalPages);
      return;
    }

    final int effectivePageCount;
    if (mainPageCount > totalPages) {
      // Header page count is ahead of physical pages - this can happen after an unclean shutdown
      // where async-flushed compaction pages did not all reach disk before the header was updated.
      // Serve what is physically present rather than returning empty.
      LogManager.instance()
          .log(this, Level.WARNING,
              "Compacted index '%s' main page 0 has an invalid pageNumber=%d totalPages=%d; serving %d available pages (some entries may be missing due to an unclean shutdown)",
              null, getName(), mainPageCount, totalPages, totalPages);
      effectivePageCount = totalPages;
    } else {
      effectivePageCount = mainPageCount;
    }

    // #5517: hashed ONCE here and probed against every series' filter below. The flag is separate from the hash and is
    // set ONLY once a hash has actually been produced: every long is a legal hash, so no value of it could stand for
    // "absent", and probing with a hash that is not the key's would skip series that hold it - a false negative, the
    // one thing this must never do. Anything that cannot be hashed - a partial key, a null component, a value that
    // fails to serialize - searches every series exactly as before #5517.
    final LSMTreeIndexBloomFilter filters = bloomFilter;
    long keyHash = 0L;
    // A series compacted before -0.0 was canonicalised hashed it as -0.0: its filter is probed under that spelling too, or
    // the entry would be missed until the index is rebuilt (issue #8920)
    long legacyZeroHash = 0L;
    boolean useLegacyZeroHash = false;
    boolean useFilters = false;
    if (filters != null && bloomFilterEnabled && isBloomHashable(convertedKeys)) {
      try {
        final Binary serialized = serializeKeyForHashing(BLOOM_KEY_BUFFER.get(), convertedKeys);
        if (serialized != null) {
          keyHash = LSMTreeIndexBloomFilter.hashKey(serialized);
          useFilters = true;
          final Object[] negatedZeros = BinaryComparator.withNegativeZeros(convertedKeys);
          if (negatedZeros != null) {
            legacyZeroHash = LSMTreeIndexBloomFilter.hashKey(serializeKeyAsWrittenForHashing(BLOOM_KEY_BUFFER.get(), negatedZeros));
            useLegacyZeroHash = true;
          }
        }
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.FINE,
            "Cannot hash the lookup key of index '%s' for its bloom filters, searching every series (error=%s)", null,
            componentName, e.toString());
      }
    }

    for (int pageNumber = effectivePageCount - 1; pageNumber > 0; ) {
      final BasePage lastPage = transaction.getPageForAbsoluteReads(new PageId(database, file.getFileId(), pageNumber), pageSize);

      final int rootPageCount = getCompactedPageNumberOfSeries(lastPage);

      if (rootPageCount == 0) {
        // EMPTY ROOT PAGE, GET THE PREVIOUS ONE. THIS SHOULD NEVER HAPPEN
        pageNumber--;
        continue;
      }

      pageNumber -= rootPageCount;

      if (useFilters) {
        final int fingerprint = seriesFingerprint(lastPage);
        if (!filters.mightContain(pageNumber, rootPageCount, fingerprint, keyHash)
            && !(useLegacyZeroHash && filters.mightContain(pageNumber, rootPageCount, fingerprint, legacyZeroHash))) {
          // THE SERIES PROVABLY DOES NOT HOLD THE KEY: SKIP ITS ROOT AND DATA PAGES ENTIRELY
          bloomSkippedSeries.increment();
          --pageNumber;
          continue;
        }
        bloomProbedSeries.increment();
      }

      final PageId pageId = new PageId(database, file.getFileId(), pageNumber);
      final BasePage rootPage = transaction.getPageForAbsoluteReads(pageId, pageSize);

      if (pageId.getPageNumber() > 0) {
        final int rootPageId = getCompactedPageNumberOfSeries(rootPage);
        if (rootPageId != 0) {
          // COMPACTED PAGE NUMBER IS NOT 0. THIS SHOULD NEVER HAPPEN
          LogManager.instance()
              .log(this, Level.WARNING, "Compacted index '%s' root page %s has an invalid pageNumber=%d", null, getName(), pageId,
                  rootPageId);
          return;
        }
      }

      final Binary rootPageBuffer = new Binary(rootPage.slice());
      final LookupResult resultInRootPage = lookupInPage(rootPage.getPageId().getPageNumber(), rootPageCount + 1, rootPageBuffer,
          convertedKeys, 1);

      if (!resultInRootPage.outside) {
        // IT'S IN PAGE RANGE
        int pageInSeries = resultInRootPage.keyIndex;
        // Unique indexes are exempt: a unique key holds a single value that never overflows a page, so the shared-leaf
        // layout cannot occur and the extra preceding-leaf read below is pure overhead.
        final int firstMatchingRootEntry = !unique && resultInRootPage.found && resultInRootPage.valueBeginPositions != null
            ? resultInRootPage.keyIndex - resultInRootPage.valueBeginPositions.length + 1
            : -1;

        if (resultInRootPage.found) {
          if (pageInSeries >= rootPageCount)
            // LAST ITEM + FOUND = IT'S THE LAST ELEMENT OF THE LAST PAGE
            --pageInSeries;
        } else
          // NOT FOUND: GET THE PREVIOUS PAGE
          --pageInSeries;

        if (resultInRootPage.valueBeginPositions != null && resultInRootPage.valueBeginPositions.length > 1) {
          // Newest leaf first. A key whose values overflow one leaf is written oldest-chunk-first onto ascending pages, so
          // walking the root entries in order would visit the oldest chunk first. That inverts the deletion semantics of
          // lookupInPageAndAddInResultset, whose deletedRIDs set only suppresses RIDs encountered AFTER the tombstone: a
          // tombstone in an early chunk would then kill the live re-add sitting in a later chunk. Every other level of this
          // reader (mutable pages, series, values within a page) already walks newest to oldest for the same reason.
          final List<RID> pages = readAllValuesFromResult(rootPageBuffer, resultInRootPage);
          for (int p = pages.size() - 1; p > -1; --p) {
            final int pageNum = (int) pages.get(p).getPosition();
            if (pageNum < 1)
              continue;

            final BasePage currentPage = transaction
                .getPageForAbsoluteReads(new PageId(database, file.getFileId(), pageNum), pageSize);
            final Binary currentPageBuffer = new Binary(currentPage.slice());
            final int count = getCount(currentPage);

            if (!sink.onPage(currentPage, currentPageBuffer, count))
              return;
          }
        } else {
          final int pageNum = rootPage.getPageId().getPageNumber() + 1 + pageInSeries;
          final BasePage currentPage = transaction.getPageForAbsoluteReads(new PageId(database, file.getFileId(), pageNum), pageSize);
          final Binary currentPageBuffer = new Binary(currentPage.slice());
          final int count = getCount(currentPage);

          if (!sink.onPage(currentPage, currentPageBuffer, count))
            return;
        }

        // Compacted files written before the shared-leaf writer safeguard can store the first chunk of an overflowing key on
        // the leaf that ends with the preceding key. Later chunks have root entries for the searched key, but that first chunk
        // is reachable only through the immediately preceding leaf. The result set removes any overlap.
        if (firstMatchingRootEntry > 0) {
          final int precedingPageNum = rootPage.getPageId().getPageNumber() + firstMatchingRootEntry;
          final BasePage precedingPage = transaction
              .getPageForAbsoluteReads(new PageId(database, file.getFileId(), precedingPageNum), pageSize);
          final Binary precedingPageBuffer = new Binary(precedingPage.slice());
          final int precedingCount = getCount(precedingPage);

          if (!sink.onPage(precedingPage, precedingPageBuffer, precedingCount))
            return;
        }
      }

      --pageNumber;
    }
  }

  /**
   * The entries of every series in {@code range}, see {@link LSMTreeIndex#estimateRange}. The root of a series names the lowest key of
   * each of its leaves, so only the leaves the two bounds fall in are read; each leaf between them counts as the fuller of the two.
   */
  long estimateRange(final ProbeRange range) throws IOException {
    long total = 0L;
    for (int pageNumber = Math.min(getCompactedPageNumberOfSeries(getHeaderPage()), getTotalPages()) - 1; pageNumber > 0; --pageNumber) {
      final int leaves = getCompactedPageNumberOfSeries(getSeriesPage(pageNumber));
      if (leaves == 0 || leaves > pageNumber)
        // EMPTY OR INVALID SERIES MARKER: SKIP THE PAGE (same tolerance as newIterators)
        continue;
      pageNumber -= leaves;
      total += estimateRangeInSeries(pageNumber, leaves, range);
    }
    return total;
  }

  private long estimateRangeInSeries(final int rootPageNumber, final int leaves, final ProbeRange range) throws IOException {
    final Binary root = new Binary(getSeriesPage(rootPageNumber).slice());
    // The leaf a bound falls in is the last one whose lowest key comes before it
    final int first = range.lower() == null ? 0 :
        Math.max(0, entriesBefore(rootPageNumber, leaves, root, range.lower(), !range.lowerInclusive()) - 1);
    final int last = range.upper() == null ? leaves - 1 :
        Math.max(0, entriesBefore(rootPageNumber, leaves, root, range.upper(), range.upperInclusive()) - 1);
    if (last < first)
      return 0L;

    final BasePage firstLeaf = getSeriesPage(rootPageNumber + 1 + first);
    if (first == last)
      return estimateRangeInPage(firstLeaf, range);

    final BasePage lastLeaf = getSeriesPage(rootPageNumber + 1 + last);
    long entries = estimateRangeInPage(firstLeaf, range) + estimateRangeInPage(lastLeaf, range);
    if (last - first > 1) {
      final ProbeRange wholeLeaf = new ProbeRange(null, true, null, true);
      entries += (last - first - 1) * Math.max(estimateRangeInPage(firstLeaf, wholeLeaf), estimateRangeInPage(lastLeaf, wholeLeaf));
    }
    return entries;
  }

  private BasePage getSeriesPage(final int pageNumber) throws IOException {
    return database.getTransaction().getPage(new PageId(database, file.getFileId(), pageNumber), pageSize);
  }

  /**
   * The header page of the file, which says how many pages hold published series. It is the only page of the file that changes
   * once written: an incremental compaction round appends its series after the published ones and then rewrites the header to
   * name them, together with the swap that puts in the new, empty mutable file. A {@code REPEATABLE_READ} transaction must not
   * pin it (issue #13050): the header it read first names the series of an earlier round only, and the mutable file it reads
   * afterwards no longer holds the entries that round moved into the new series, so a key committed before the transaction began
   * would answer no entry, and a duplicate of it would pass the uniqueness check. The series themselves never change, so they
   * stay pinned like any other page.
   */
  private BasePage getHeaderPage() throws IOException {
    return database.getTransaction().getPageForAbsoluteReadsNeverPinned(new PageId(database, file.getFileId(), 0), pageSize);
  }

  private int getCompactedPageNumberOfSeries(final BasePage currentPage) {
    return currentPage.readInt(INT_SERIALIZED_SIZE + INT_SERIALIZED_SIZE + BYTE_SERIALIZED_SIZE);
  }

  /**
   * Runs {@link #checkRootPagesKeyOrder(int, int)} once per loaded instance and records the outcome, so an index left
   * physically mis-ordered by an older build is reported at startup instead of silently under-returning on every
   * lookup. Never propagates: a failure to run the check must not stop the database from opening.
   * <p>
   * The operator-facing report is {@link LSMTreeIndex#getUpgradeWarning()}, which the schema load logs once per
   * LOGICAL index together with the {@code REBUILD INDEX} command that repairs it, and which
   * {@code schema:indexes} exposes so the affected set can be queried rather than grepped out of a startup log
   * (#5802). What stays here is the physical evidence - page and entry numbers of THIS bucket sub-index - which is
   * support detail, not something an operator acts on, so it goes to FINE.
   */
  void checkKeyOrderOnLoad() {
    if (keyOrderCheckedOnLoad)
      return;

    try {
      final List<String> problems = checkRootPagesKeyOrder(MAX_SERIES_CHECKED_ON_LOAD, MAX_PROBLEMS_REPORTED_ON_LOAD);
      // A completed run always publishes the definitive verdict, INCLUDING the clean one: it is what clears a stale
      // "could not be verified" left by an earlier attempt that failed.
      keyOrderMismatch = problems.isEmpty() ? null : KEY_ORDER_MISMATCH_WARNING;
      keyOrderCheckedOnLoad = true;
      if (!problems.isEmpty())
        LogManager.instance().log(this, Level.FINE,
            "Index '%s' is physically ordered differently than the current key comparator. Details: %s", null, getName(),
            problems);
    } catch (final Exception e) {
      // A check that could not run must not be reported as a clean one: leaving this null would send an operator back
      // to grepping the startup log, which is what this path exists to remove. Rebuilding is a valid response to
      // "unverifiable" too - it makes the order correct by construction - so the remedy the advisory names holds.
      //
      // Deliberately WITHOUT setting keyOrderCheckedOnLoad, so the next load of this component retries. This callback
      // runs on every component load, including the Raft apply path on a replica and a snapshot resync, where a page
      // read can fail transiently; the component instance is reused across those loads, so latching the failure would
      // pin false "needs rebuild" advice on a healthy index for the lifetime of the database. The retry costs the
      // bounded root-page read again and only in the already-failing case, and a later success clears the verdict.
      keyOrderMismatch = KEY_ORDER_UNVERIFIABLE_WARNING;
      LogManager.instance()
          .log(this, Level.WARNING, "Cannot verify the physical key order of index '%s', retrying on the next load (error=%s)",
              null, getName(), e.getMessage());
    }
  }

  /**
   * The verdict of {@link #checkKeyOrderOnLoad()}, or {@code null} when it found nothing or could not run. Reading a
   * cached field is what lets {@link LSMTreeIndex#getUpgradeWarning()} honour its "cheap and side-effect free"
   * contract: it is called per index on every schema listing and must not touch a page to answer.
   */
  String getKeyOrderMismatch() {
    return keyOrderMismatch;
  }

  /**
   * Bounded variant of {@link #checkKeyOrder(int)} for the open path: it only reads the root page of the most recent
   * compacted series (one entry per leaf page, so a handful of page reads per index) and checks their order. An index
   * physically written under a different key order - the state an upgrade past #5321 leaves behind for keys with
   * multi-byte UTF-8 characters - carries the very same disorder in its root pages, so this catches it at startup and
   * points at a rebuild, instead of the divergence surfacing much later as a lookup that silently returns fewer rows
   * than a scan.
   *
   * @param maxSeries   maximum number of series to inspect, starting from the most recent one
   * @param maxProblems maximum number of problems to describe
   */
  public List<String> checkRootPagesKeyOrder(final int maxSeries, final int maxProblems) throws IOException {
    final List<String> problems = new ArrayList<>();

    final int totalPages = getTotalPages();
    if (totalPages < 2)
      return problems;

    final BasePage mainPage = database.getPageManager()
        .getImmutablePage(new PageId(database, file.getFileId(), 0), pageSize, false, true);

    final int effectivePageCount = Math.min(getCompactedPageNumberOfSeries(mainPage), totalPages);

    int series = 0;
    for (int pageNumber = effectivePageCount - 1; pageNumber > 0 && series < maxSeries && problems.size() < maxProblems; ) {
      final BasePage lastPage = database.getPageManager()
          .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, true);

      final int rootPageCount = getCompactedPageNumberOfSeries(lastPage);
      if (rootPageCount == 0 || rootPageCount > pageNumber) {
        // EMPTY OR INVALID SERIES MARKER: LEAVE IT TO THE FULL CHECK, JUST MOVE TO THE PREVIOUS PAGE
        --pageNumber;
        continue;
      }

      pageNumber -= rootPageCount;

      final BasePage rootPage = database.getPageManager()
          .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, true);

      checkKeyOrderInPage(rootPage, getCount(rootPage), problems, maxProblems);

      ++series;
      --pageNumber;
    }

    return problems;
  }

  /**
   * A cheap identity for a compacted series, taken from the header of its LAST data page - the page the lookup path
   * has already read to learn how long the series is, so this costs no extra I/O on either side.
   * <p>
   * It exists because a bloom filter entry names its series by POSITION, and a position can be reused: an aborted
   * compaction round leaves its pages unreachable and a later round writes a different series over them. Page count
   * alone can coincide; ending with the same number of entries occupying the same bytes as well is not something two
   * different series do by accident. Defined once here so the compaction and the lookup can never compute it
   * differently.
   */
  int seriesFingerprint(final BasePage lastPageOfSeries) {
    return getCount(lastPageOfSeries) * 31 + getValuesFreePosition(lastPageOfSeries);
  }

  /** The per-series bloom filters of this file, or null when it has none. */
  public LSMTreeIndexBloomFilter getBloomFilter() {
    return bloomFilter;
  }

  /**
   * Whether lookups consult the filters. FALSE with {@code arcadedb.indexBloomFilterRate} at 0, in which case the
   * component may still be attached (so a compaction publishes into the file this index already owns) but is never
   * read. Captured at load: changing the rate at runtime affects writing immediately and reading at the next open.
   */
  public boolean isBloomFilterEnabled() {
    return bloomFilterEnabled && bloomFilter != null;
  }

  /** Series a bloom filter spared this file from reading since it was loaded (#5517). */
  public long getBloomSkippedSeries() {
    return bloomSkippedSeries.sum();
  }

  /** Series read despite being probed: they held the key, or the filter returned a false positive. */
  public long getBloomProbedSeries() {
    return bloomProbedSeries.sum();
  }

  @Override
  public Map<String, Long> getStats() {
    final Map<String, Long> stats = super.getStats();
    stats.put("bloomSkippedSeries", bloomSkippedSeries.sum());
    stats.put("bloomProbedSeries", bloomProbedSeries.sum());
    return stats;
  }

  /**
   * Links the {@code .bfidx} component written for this file, resolved by name after the whole schema is loaded (every
   * component is registered by then, and the pair is created together so the names cannot drift).
   */
  public void attachBloomFilter() {
    if (bloomFilter != null)
      return;

    // Adopt the component whatever the configured rate is. The rate decides whether the filters are CONSULTED (see
    // bloomFilterEnabled below), not whether this index knows about its own file: leaving it unadopted would let a
    // later compaction - after the rate is raised at runtime - create a SECOND physical file for the same logical
    // name, orphaning the first and making the name ambiguous at the next open.
    final Component component = database.getSchema().getEmbedded()
        .getFileByName(getName() + LSMTreeIndexBloomFilter.NAME_SUFFIX);
    if (component instanceof LSMTreeIndexBloomFilter filter) {
      filter.loadDirectory();
      bloomFilter = filter;
    }

    // A rate of 0 means "off", and off has to mean the filters on disk are not consulted either - otherwise there is
    // no way to answer whether a lookup result depends on them. Read once, here: this gates a per-lookup path, and a
    // configuration lookup per lookup is exactly the kind of cost this feature exists to remove.
    bloomFilterEnabled = database.getConfiguration().getValueAsFloat(GlobalConfiguration.INDEX_BLOOM_FILTER_RATE) > 0;
  }

  /**
   * The filter component to publish into, adopting the one already registered for this index before creating a new
   * file - a second file for the same logical name would orphan the first and make the name ambiguous at load.
   */
  LSMTreeIndexBloomFilter getOrCreateBloomFilter() throws IOException {
    LSMTreeIndexBloomFilter filter = bloomFilter;
    if (filter == null) {
      attachBloomFilter();
      filter = bloomFilter;
    }
    if (filter == null) {
      filter = LSMTreeIndexBloomFilter.createOrLoad(this);
      bloomFilter = filter;
    }
    return filter;
  }

  /**
   * Whether a key can be hashed for the filters at all. A partial key is a RANGE and no hash answers for a range; a
   * null component is not something the filters were built over. Both fall back to searching every series.
   */
  private boolean isBloomHashable(final Object[] convertedKeys) {
    if (convertedKeys == null || convertedKeys.length != binaryKeyTypes.length)
      return false;

    for (final Object key : convertedKeys)
      if (key == null)
        return false;

    return true;
  }

  @Override
  public void drop() throws IOException {
    final LSMTreeIndexBloomFilter filter = bloomFilter;
    bloomFilter = null;
    if (filter != null)
      filter.dropQuietly();
    super.drop();
  }

  /**
   * Registers a series cursor over this file. The caller passes a token it keeps strongly referenced for as long as it
   * may still read a page, and hands the returned registration back to {@link #onCursorClosed(WeakReference)}.
   */
  WeakReference<Object> onCursorOpened(final Object liveToken) {
    final WeakReference<Object> registration = new WeakReference<>(liveToken);
    activeCursors.add(registration);
    return registration;
  }

  void onCursorClosed(final WeakReference<Object> registration) {
    activeCursors.remove(registration);
  }

  /**
   * Live series cursors over this file; the file cannot be physically dropped while this is > 0.
   * <p>
   * Named {@code count...} rather than {@code get...} because it is NOT a plain accessor (#5662): it walks the
   * registrations and drops the ones whose cursor has been collected, the same purge-on-read a {@code WeakHashMap}
   * does. That makes it O(live cursors) and gives it a side effect - it can emit a warning. Both are irrelevant on the
   * one path that calls it, the retired-file drop, and neither is what a caller would expect from a getter.
   */
  public int countActiveCursors() {
    purgeCollectedCursors();
    return activeCursors.size();
  }

  /**
   * Drops the registrations whose cursor has been collected without being closed, and says so: they are the only way
   * an entry can be left behind, since {@link #onCursorClosed(WeakReference)} removes its own. Called from
   * {@link #countActiveCursors()}, which the retired-file drop consults, so an abandoned cursor delays the drop until
   * the next GC instead of forever.
   * <p>
   * Nothing else purges, so on a file that is never retired the cleared references sit here unreclaimed. They are
   * empty {@link WeakReference} shells bounded by the number of cursors actually leaked over the file's lifetime -
   * a few dozen bytes each in a case that is already a bug - and they are gone the moment a drop is attempted. Purging
   * from {@link #onCursorOpened(Object)} instead would put that walk on the scan-open path to reclaim nothing that
   * matters.
   */
  private void purgeCollectedCursors() {
    int leaked = 0;
    for (final Iterator<WeakReference<Object>> it = activeCursors.iterator(); it.hasNext(); ) {
      if (it.next().get() == null) {
        it.remove();
        ++leaked;
      }
    }

    if (leaked > 0)
      LogManager.instance().log(this, Level.WARNING,
          "Reclaimed %d cursor(s) on compacted index '%s' that were garbage collected without being closed: the file "
              + "could not be dropped until now. Please report this, the scan that opened them is leaking.", leaked, getName());
  }

  /**
   * Number of entries held by the data pages of the published series, counted from the page headers the first time it
   * is asked for when no compaction has kept it up to date.
   */
  long getEntryCount() {
    long count = entryCount;
    if (count > -1)
      return count;

    final int totalPages = getTotalPages();
    count = 0;
    if (totalPages > 0) {
      try {
        final BasePage mainPage = database.getPageManager()
            .getImmutablePage(new PageId(database, file.getFileId(), 0), pageSize, false, true);
        final int effectivePageCount = Math.min(getCompactedPageNumberOfSeries(mainPage), totalPages);
        // page 0 is the root of the first series; past it a root page carries 0 where a data page carries its position
        for (int pageNumber = 1; pageNumber < effectivePageCount; ++pageNumber) {
          final BasePage page = database.getPageManager()
              .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, true);
          if (getCompactedPageNumberOfSeries(page) > 0)
            count += getCount(page);
        }
      } catch (final IOException e) {
        throw new IndexException("Error on counting the entries of compacted index '" + getName() + "'", e);
      }
    }
    entryCount = count;
    return count;
  }

  /** Sets the entry count of a file whose whole content the caller has just written. */
  void setEntryCount(final long entryCount) {
    this.entryCount = entryCount;
  }

  /** Adds the entries of a series just published, unless the count is still unknown (it is then counted in full). */
  void addEntries(final long entries) {
    if (entryCount > -1)
      entryCount += entries;
  }

  /**
   * Number of compacted series currently published (page 0's counter), walking the same root-page chain the
   * readers walk. Grows by at least one per incremental compaction round - more when the round is RAM-bound -
   * and collapses back to one after a full compaction.
   */
  public int getSeriesCount() {
    final int totalPages = getTotalPages();
    if (totalPages < 1)
      return 0;

    try {
      final BasePage mainPage = database.getPageManager()
          .getImmutablePage(new PageId(database, file.getFileId(), 0), pageSize, false, true);
      final int effectivePageCount = Math.min(getCompactedPageNumberOfSeries(mainPage), totalPages);

      int series = 0;
      for (int pageNumber = effectivePageCount - 1; pageNumber > 0; ) {
        final BasePage lastPage = database.getPageManager()
            .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, true);

        final int rootPageCount = getCompactedPageNumberOfSeries(lastPage);
        if (rootPageCount == 0 || rootPageCount > pageNumber) {
          // EMPTY OR INVALID SERIES MARKER: SKIP THE PAGE (same tolerance as newIterators)
          --pageNumber;
          continue;
        }

        pageNumber -= rootPageCount;
        ++series;
        --pageNumber;
      }
      return series;
    } catch (final IOException e) {
      throw new IndexException("Error on counting the series of compacted index '" + getName() + "'", e);
    }
  }

  /**
   * Readers only see the pages page 0's series counter has published ({@link #newIterators} clamps to it):
   * an in-flight compaction flushes its series pages BEFORE bumping the counter, and a failed round leaves
   * orphans beyond it (#4946). The full key-order walk must apply the same clamp, or it inspects pages no
   * reader would ever touch - half-written or orphaned - and reports a healthy index as corrupt.
   */
  @Override
  protected int getCheckablePages() {
    final int totalPages = getTotalPages();
    if (totalPages < 1)
      return totalPages;

    try {
      final BasePage mainPage = database.getPageManager()
          .getImmutablePage(new PageId(database, file.getFileId(), 0), pageSize, false, true);
      return Math.min(getCompactedPageNumberOfSeries(mainPage), totalPages);
    } catch (final IOException e) {
      // let the walk itself surface the unreadable page 0
      return totalPages;
    }
  }

  /**
   * #4946: rolls the in-RAM page count back to the pre-compaction value after a failed compaction round.
   * The orphaned leaf pages flushed by the failed round stay on disk but become unreachable: page 0's series
   * counter never included them, and with the count rolled back {@link #setCompactedTotalPages} of a LATER
   * successful round no longer publishes them (they are overwritten by that round's own pages instead).
   */
  void rollbackPageCountTo(final int pages) {
    rolledBackPagesHorizon = Math.max(rolledBackPagesHorizon, pageCount.get());
    pageCount.set(pages);
  }

  /**
   * Records that a failed round could not roll the page count back to {@code pages} yet (issue #14339): the count stays as it is, and
   * nothing appends to the file until {@link #settleOwedRollback} has run. The pages the round wrote are its rolled-back horizon from
   * now on, as with {@link #rollbackPageCountTo}.
   */
  void oweRollbackTo(final int pages) {
    rolledBackPagesHorizon = Math.max(rolledBackPagesHorizon, pageCount.get());
    owedRollbackTo = pages;
  }

  /** The page count a failed round still owes the file a rollback to, -1 when none. */
  int getOwedRollback() {
    return owedRollbackTo;
  }

  /** Makes the owed rollback, once no write of the round that owes it can reach the file any more. */
  void settleOwedRollback() {
    final int pages = owedRollbackTo;
    if (pages < 0)
      return;
    rollbackPageCountTo(pages);
    owedRollbackTo = -1;
  }

  /**
   * The page count to go back to when the file holds pages past the ones its header publishes (issue #16394), -1 when it does not.
   * Only asked between two rounds, when no such page belongs to a round still running.
   * <p>
   * A file attached with no series (an in-place rebuild of an index with no entries) publishes 0 pages and holds its header page, which
   * stays. That header was written by the swap, so it has a version: one without is a page the storage returned as zeros, and what it
   * published is unknown.
   *
   * @throws PageCorruptionException when the header page reads as never written: going on would write over series it may have published
   */
  int getPagesBeforeUnpublishedOnes() throws IOException {
    final int pages = pageCount.get();
    if (pages < 2)
      return -1;
    final BasePage header = database.getPageManager()
        .getImmutablePage(new PageId(database, file.getFileId(), 0), pageSize, false, true);
    if (header.getVersion() == 0)
      LSMTreeIndexCompactor.requireWrittenPage(this, header);
    final int publishedPages = Math.max(1, getCompactedPageNumberOfSeries(header));
    return publishedPages < pages ? publishedPages : -1;
  }

  /**
   * A page of a series is written by the round that appends the series and never again once published; the header page is rewritten by
   * every round.
   */
  @Override
  public boolean isNeverRewrittenOncePublished(final int pageNumber) {
    return pageNumber > 0;
  }

  /**
   * The published series whose root page was never written (issue #16394): every lookup that reaches one fails. Left by a version that
   * published the pages of a compaction killed half way. The key order check finds nothing wrong in such a page, which has no entries.
   */
  List<String> checkSeriesRoots(final int maxProblems) {
    final List<String> problems = new ArrayList<>();
    final int pages = getCheckablePages();
    for (int pageNumber = 1; pageNumber < pages && problems.size() < maxProblems; ++pageNumber)
      try {
        // the first data page of a series follows its root
        if (getCompactedPageNumberOfSeries(getCheckedPage(pageNumber)) == 1 && isBlankPage(getCheckedPage(pageNumber - 1)))
          problems.add("page " + (pageNumber - 1) + " of '" + getName() + "' is the root of a compacted series and was never written");
      } catch (final Exception e) {
        problems.add("page " + pageNumber + " of '" + getName() + "' cannot be read (" + e.getMessage() + ")");
      }
    return problems;
  }

  private BasePage getCheckedPage(final int pageNumber) throws IOException {
    return database.getPageManager().getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, true);
  }

  protected MutablePage setCompactedTotalPages() throws IOException {
    return setCompactedTotalPages(getTotalPages());
  }

  /**
   * The header page naming {@code totalPages} as the published pages. Besides the swap that publishes a round, used to put back
   * what the header named before a swap that could not be made durable (issue #14462), so the pages of that round stay
   * unpublished and are overwritten by the next one (#4946).
   */
  protected MutablePage setCompactedTotalPages(final int totalPages) throws IOException {
    final MutablePage mainPage = database.getPageManager()
        .getMutablePage(new PageId(database, file.getFileId(), 0), pageSize, false, true);
    mainPage.writeInt(INT_SERIALIZED_SIZE + INT_SERIALIZED_SIZE + BYTE_SERIALIZED_SIZE, totalPages);
    return mainPage;
  }

  /** The pages the header page publishes now, read before a swap rewrites it so a failed swap can put it back (issue #14462). */
  protected int getPublishedTotalPages() throws IOException {
    return getCompactedPageNumberOfSeries(
        database.getPageManager().getImmutablePage(new PageId(database, file.getFileId(), 0), pageSize, false, true));
  }
}
