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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TrackableBinary;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.index.EmptyIndexCursor;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.Type;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.logging.Level;

import static com.arcadedb.database.Binary.BYTE_SERIALIZED_SIZE;
import static com.arcadedb.database.Binary.INT_SERIALIZED_SIZE;

public class LSMTreeIndexMutable extends LSMTreeIndexAbstract {
  public static final int                   CURRENT_VERSION     = 1;
  public static final String                UNIQUE_INDEX_EXT    = "umtidx";
  public static final String                NOTUNIQUE_INDEX_EXT = "numtidx";
  private static final IndexCursor          EMPTY_CURSOR        = new EmptyIndexCursor();
  private             LSMTreeIndexCompacted subIndex            = null;
  private             int                   minPagesToScheduleACompaction;
  private             int                   currentMutablePages = 0;
  private final       PageIdCache           pageIds             = new PageIdCache(this);
  private volatile    LSMTreeIndexDeadRuns  deadRuns            = new LSMTreeIndexDeadRuns(this);
  // how many single values the removals of this index read to decide whether to skip a repeated marker: lets a test pin that
  // removing one (key, RID) does not read the other values of the key (#11935). A plain long on purpose: it is bumped on every
  // removal, and only a single-threaded test reads it, so an increment lost to a concurrent removal costs nothing
  private             long                  removeValuesRead    = 0;
  private             long                  keyPresentProbes    = 0;

  // Why the last onAfterLoad() of a schema load could not attach the sub-index, reported once the schema entries are read
  private String subIndexLoadError;
  // Why the compacted sub-index the header names is not attached, null while it is (or the header names none). Unlike
  // subIndexLoadError it is kept after it is logged: the index serves its mutable pages only while it is set, and CHECK DATABASE
  // reports it as a corrupted index for as long as it is, so FIX rebuilds it (issue #12348)
  private volatile String detachedSubIndex;
  // Run by a range cursor between its seek in a page and the walk of that page, so a test can commit in between (issue #13925)
  private volatile Runnable afterRangeSeekForTest;

  /**
   * Called at creation time.
   */
  protected LSMTreeIndexMutable(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath, final ComponentFile.MODE mode, final Type[] keyTypes, final int pageSize,
      final NULL_STRATEGY nullStrategy) throws IOException {
    super(mainIndex, database, name, unique, filePath, unique ? UNIQUE_INDEX_EXT : NOTUNIQUE_INDEX_EXT, mode, keyTypes, pageSize,
        CURRENT_VERSION, nullStrategy);
    database.checkTransactionIsActive(database.isAutoTransaction());
    createNewPage();
    minPagesToScheduleACompaction = database.getConfiguration()
        .getValueAsInteger(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE);
  }

  /**
   * Called at cloning time.
   */
  protected LSMTreeIndexMutable(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath, final Type[] keyTypes, final byte[] storageKeyTypes, final int pageSize,
      final int version, final LSMTreeIndexCompacted subIndex, final NULL_STRATEGY nullStrategy) throws IOException {
    super(mainIndex, database, name, unique, filePath, unique ? UNIQUE_INDEX_EXT : NOTUNIQUE_INDEX_EXT, keyTypes, storageKeyTypes,
        pageSize, version, nullStrategy);
    this.subIndex = subIndex;
    minPagesToScheduleACompaction = database.getConfiguration()
        .getValueAsInteger(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE);
  }

  /**
   * Raised by the load of an index file whose header page is missing or blank (issue #10046), which the component
   * factory answers by leaving the file out of the schema rather than serving it. Package-private: only the factory
   * handlers in {@link LSMTreeIndex} catch it.
   */
  static final class MissingHeaderException extends IndexException {
    MissingHeaderException(final String message) {
      super(message);
    }
  }

  /**
   * Called at load time (1st page only).
   *
   * @throws MissingHeaderException when the file has no header page (yet), see {@link #onAfterLoad()}
   */
  protected LSMTreeIndexMutable(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath, final int id, final ComponentFile.MODE mode, final int pageSize,
      final int version) throws IOException {
    super(mainIndex, database, name, unique, filePath, id, mode, pageSize, version);
    // A file with no page at all has no header to read, and reading page 0 anyway would invent a zeroed one - and cache
    // it - instead of failing (issue #10046). An HA follower holds such a file between the entry that creates a
    // compaction's new files and the one that writes their pages, and keeps it if the sequence is cut short. A header
    // page committed and not flushed yet is counted (issue #12101, see PaginatedComponent), so it is not taken for one.
    if (getTotalPages() == 0)
      throw new MissingHeaderException("Index file '" + name + "' has no header page");
    onAfterLoad();
  }

  /** Whether {@code headerPage}, the first of a mutable index file, was never written: a header declares at least one key column. */
  public static boolean isBlankHeaderPage(final BasePage headerPage) {
    return headerPage.readByte(INT_SERIALIZED_SIZE + INT_SERIALIZED_SIZE + BYTE_SERIALIZED_SIZE + INT_SERIALIZED_SIZE
        + INT_SERIALIZED_SIZE) <= 0;
  }

  @Override
  public void close() {
    if (subIndex != null)
      subIndex.close();
    super.close();
  }

  @Override
  public void onAfterLoad() {
    // RELOAD THE PAGE. THIS CAN BE CALLED AT CREATION OF THE OBJECT (CONSTRUCTOR) OR IN A TX WHEN DATABASE STRUCTURE CHANGES
    // A NEW OBJECT: A SCAN THAT STARTED BEFORE KEEPS WHAT IT FOUND TO ITSELF
    deadRuns = new LSMTreeIndexDeadRuns(this);
    subIndexLoadError = null;
    detachedSubIndex = null;
    int headerSubIndexFileId = 0;
    try {
      final BasePage currentPage = this.database.getTransaction().getPage(new PageId(database, file.getFileId(), 0), pageSize);

      int pos = INT_SERIALIZED_SIZE + INT_SERIALIZED_SIZE + BYTE_SERIALIZED_SIZE + INT_SERIALIZED_SIZE;

      // #4960: every page in this file was created after the last compaction (splitIndex starts a fresh
      // file), so the whole file counts towards the next auto-compaction. Hardcoding 1 here undercounted
      // after every restart, deferring the scheduled compaction by up to a full threshold of new pages.
      currentMutablePages = Math.max(1, getTotalPages());

      final int subIndexFileId = currentPage.readInt(pos);
      headerSubIndexFileId = subIndexFileId;

      pos += INT_SERIALIZED_SIZE;

      // The header carries the STORAGE type of each key column, so this file keeps whatever encoding it was created
      // with: one written before #5703 declares TYPE_RID and goes on reading fixed-width LINK keys.
      final int len = currentPage.readByte(pos++);
      if (len <= 0)
        // Every index has at least one key column, so a header declaring none is a page that was never written: served
        // as is, it made every lookup and range scan fail with an ArrayIndexOutOfBoundsException (issue #10046). Later
        // callers of this hook run it on an instance the load constructor has just validated, so only that one hits it.
        throw new MissingHeaderException("Index file '" + componentName + "' has a blank header page (key columns=" + len + ")");

      final byte[] loadedStorageKeyTypes = new byte[len];
      for (int i = 0; i < len; ++i)
        loadedStorageKeyTypes[i] = currentPage.readByte(pos++);

      this.storageKeyTypes = loadedStorageKeyTypes;
      this.binaryKeyTypes = declaredKeyTypes(this.storageKeyTypes);

      this.keyTypes = new Type[len];
      for (int i = 0; i < len; ++i)
        this.keyTypes[i] = Type.getByBinaryType(binaryKeyTypes[i]);

      minPagesToScheduleACompaction = database.getConfiguration()
          .getValueAsInteger(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE);

      if (subIndexFileId > 0) {
        subIndex = (LSMTreeIndexCompacted) database.getSchema().getFileById(subIndexFileId);
        subIndex.mainIndex = mainIndex;
        subIndex.binaryKeyTypes = binaryKeyTypes;
        // The sub-index never reads its own header: every file of one index is created with, and keeps, the mutable's
        // encoding (createNewForCompaction passes it on), so inheriting it here is what the pages actually hold.
        subIndex.storageKeyTypes = storageKeyTypes;
        // The flag is not persisted in the page header: a sub-index materialised by the component factory defaults to false. It
        // must match this index, because it decides whether the tf/docLength varints trailing every posting are consumed when a
        // value is read back. A mismatch desynchronises the value stream and silently decodes the rest of the entry as garbage.
        subIndex.setStoreTermFrequency(isStoreTermFrequency());

        // Cheap (root pages only) guard against an index physically written under a different key order than the one
        // the reader applies, the state an upgrade past #5321 leaves behind: without it the index keeps serving
        // incomplete lookups silently until someone compares them against a full scan.
        subIndex.checkKeyOrderOnLoad();
      }
    } catch (final MissingHeaderException e) {
      // Not a sub-index failure: without its key types this index cannot answer anything, so it is not served at all
      throw e;
    } catch (final Exception e) {
      // #4743: do NOT repair the schema from here. This callback runs on EVERY load of the component,
      // including the Raft apply path on a replica, where a schema write throws
      // ServerIsNotTheLeaderException - which masked the real error, was retried as if it were
      // transient and finally escalated the whole database to a snapshot resync. And on a leader it
      // silently DROPPED a user index because one sub-index failed to resolve, turning a recoverable
      // and reportable condition into data loss. Detach the unreadable sub-index instead: the index
      // keeps serving its mutable pages (which is what "ignoring it" below has always claimed),
      // CHECK DATABASE reports it, and REBUILD INDEX repairs it. Detaching only affects this
      // in-memory instance - the sub-index file id is persisted only when page 0 of a NEW file is
      // created, so nothing on disk is rewritten here.
      subIndex = null;
      detachedSubIndex = headerSubIndexFileId > 0 ?
          "the compacted sub-index (file id " + headerSubIndexFileId + ") could not be loaded, so the entries it holds are not served: "
              + e.getMessage() :
          "the header page of the index could not be read: " + e.getMessage();
      // During a schema load the report waits for onAfterSchemaLoad(): this runs twice before the schema entries are read, so it
      // could neither name the index to rebuild nor tell a file the load is about to drop as a leftover no schema entry references
      // (LocalSchema.sweepOrphanBucketIndexFiles), which it reported as an index to rebuild under a name
      // no statement can reach
      if (database.getSchema().getEmbedded().isLoadingOnCurrentThread())
        subIndexLoadError = e.getMessage();
      else
        reportInvalidSubIndex(e.getMessage());
    }
  }

  @Override
  public void onAfterSchemaLoad() {
    super.onAfterSchemaLoad();
    if (subIndexLoadError != null) {
      reportInvalidSubIndex(subIndexLoadError);
      subIndexLoadError = null;
    }
  }

  /** Names the type index to rebuild when there is one: the bucket index's own name is not one a REBUILD INDEX can be given. */
  private void reportInvalidSubIndex(final String error) {
    final TypeIndex typeIndex = mainIndex != null ? mainIndex.getTypeIndex() : null;
    final String toRebuild = typeIndex != null ? typeIndex.getName() : componentName;
    LogManager.instance().log(this, Level.SEVERE,
        "Invalid sub-index for index '%s', ignoring it. WARNING: This could lead on using partial indexes. "
            + "Run 'REBUILD INDEX `%s`' to repair it (error=%s)", null, componentName, toRebuild, error);
  }

  @Override
  public void onAfterCommit() {
    // #5067: createNewPage() increments currentMutablePages eagerly inside the transaction, so a rolled
    // back transaction (e.g. a commit that failed in 1st phase after applying some index changes) discards
    // the pages but not the increments, and the counter drifts above the real page count until the next
    // reload (#5063's onAfterLoad re-derivation). The transaction's page counters are already published at
    // this point of the commit, so clamp to the real total to keep the drift from scheduling a compaction
    // early.
    final int totalPages = getTotalPages();
    if (currentMutablePages > totalPages)
      currentMutablePages = totalPages;

    if (minPagesToScheduleACompaction > 1 && currentMutablePages >= minPagesToScheduleACompaction) {
      LogManager.instance()
          .log(this, Level.FINE, "Scheduled compaction of index '%s' (currentMutablePages=%d totalPages=%d)", null, componentName,
              currentMutablePages, getTotalPages());
      DatabaseAsyncExecutorImpl.compactOrPostpone(database, mainIndex);
    }
  }

  public void put(final Object[] keys, final RID[] rids) {
    if (rids == null)
      throw new IllegalArgumentException("RIDs is null");

    internalPut(keys, rids);
  }

  public void remove(final Object[] keys) {
    internalRemove(keys, null);
  }

  public void remove(final Object[] keys, final Identifiable rid) {
    internalRemove(keys, rid);
  }

  @Override
  public void setStoreTermFrequency(final boolean storeTermFrequency) {
    super.setStoreTermFrequency(storeTermFrequency);
    if (subIndex != null)
      subIndex.setStoreTermFrequency(storeTermFrequency);
  }

  public LSMTreeIndexCompacted createNewForCompaction() throws IOException {
    final String newName = LSMTreeIndexAbstract.compactionBaseName(componentName) + "_" + System.nanoTime();

    final LSMTreeIndexCompacted compacted = new LSMTreeIndexCompacted(mainIndex, database, newName, unique,
        database.getDatabasePath() + File.separator + newName, keyTypes, storageKeyTypes, pageSize, nullStrategy);
    compacted.setStoreTermFrequency(isStoreTermFrequency());
    return compacted;
  }

  public IndexCursor iterator(final boolean ascendingOrder, final Object[] fromKeys, final boolean inclusive) throws IOException {
    if (ascendingOrder)
      return range(true, fromKeys, inclusive, null, true);

    // Descending scan from fromKeys down to the smallest key. fromKeys is the (high) start bound; the low end is open.
    // Use the explicit-direction range: the auto-detecting range() defaults to ascending when a bound is null, which
    // would silently iterate a descending request in ascending order (#5214).
    return range(false, fromKeys, inclusive, null, true);
  }

  /**
   * Auto determine if it's ascending or descending by checking the keys. In case of partial match index, pass the ascending parameter.
   * <p>
   * Unreachable through the SQL/Cypher engines today - every caller goes through the explicit-direction
   * {@link #range(boolean, Object[], boolean, Object[], boolean)} via the {@link com.arcadedb.index.RangeIndex}
   * interface - but it is a public method on a public class, so a direct caller with a mismatched-type bound
   * (e.g. a {@code String} against an {@code INTEGER} key) would otherwise hit the exact
   * {@code ClassCastException} #5932 fixed inside {@link LSMTreeIndexCursor}: {@code compareKeys()} here compares
   * the RAW caller-supplied bounds, not narrowed to the index's declared key types.
   */
  public IndexCursor range(final Object[] fromKeys, final boolean beginKeysInclusive, final Object[] toKeys,
      final boolean endKeysInclusive) throws IOException {
    final boolean ascending;
    if (fromKeys != null && toKeys != null)
      ascending = LSMTreeIndexMutable.compareKeys(comparator, binaryKeyTypes, convertKeysToDeclaredTypes(fromKeys, binaryKeyTypes),
          convertKeysToDeclaredTypes(toKeys, binaryKeyTypes)) <= 0;
    else
      ascending = true;

    return mainIndex.getLock()
        .executeInReadLock(() -> new LSMTreeIndexCursor(this, ascending, fromKeys, beginKeysInclusive, toKeys, endKeysInclusive));
  }

  public IndexCursor range(final boolean ascending, final Object[] fromKeys, final boolean beginKeysInclusive,
      final Object[] toKeys, final boolean endKeysInclusive) throws IOException {
    return mainIndex.getLock()
        .executeInReadLock(() -> new LSMTreeIndexCursor(this, ascending, fromKeys, beginKeysInclusive, toKeys, endKeysInclusive));
  }

  /** The entries of the mutable pages in {@code range}, see {@link LSMTreeIndex#estimateRange}. */
  long estimateRange(final ProbeRange range) throws IOException {
    long total = 0L;
    for (int pageNumber = getTotalPages() - 1; pageNumber > -1; --pageNumber)
      total += estimateRangeInPage(database.getTransaction()
          .getPageForAbsoluteReads(new PageId(database, file.getFileId(), pageNumber), pageSize), range);
    return total;
  }

  public LSMTreeIndexUnderlyingPageCursor newPageIterator(final int pageId, final int currentEntryInPage,
      final boolean ascendingOrder) throws IOException {
    final BasePage page = database.getTransaction().getPageForAbsoluteReads(new PageId(database, file.getFileId(), pageId), pageSize);
    return newPageIterator(page, currentEntryInPage, ascendingOrder);
  }

  /**
   * An iterator over {@code page} as it was read, starting at {@code currentEntryInPage}. A position found by a seek in a page is
   * only valid in that same read of it: a commit can put a smaller key on a mutable page at any moment and shift every entry after
   * it, so walking a fresh read from the old position starts on the wrong key (issue #13925).
   */
  public LSMTreeIndexUnderlyingPageCursor newPageIterator(final BasePage page, final int currentEntryInPage,
      final boolean ascendingOrder) {
    return new LSMTreeIndexUnderlyingPageCursor(this, page, currentEntryInPage, getHeaderSize(page.getPageId().getPageNumber()),
        storageKeyTypes, getCount(page), ascendingOrder);
  }

  LSMTreeIndexDeadRuns getDeadRuns() {
    return deadRuns;
  }

  void setAfterRangeSeekForTest(final Runnable hook) {
    afterRangeSeekForTest = hook;
  }

  Runnable getAfterRangeSeekForTest() {
    return afterRangeSeekForTest;
  }

  public LSMTreeIndexCompacted getSubIndex() {
    return subIndex;
  }

  /**
   * Why the compacted sub-index the header of this file names is not attached, or null while it is (or the header names none).
   * Set when the load could not resolve it ("File with id N was not found"): the index then answers from its mutable pages alone,
   * a partial index that, when UNIQUE, cannot refuse a duplicate of a key only the lost sub-index held (issue #12348).
   */
  public String getDetachedSubIndex() {
    return detachedSubIndex;
  }

  public IndexCursor get(final Object[] keys, final int limit) throws IOException {
    checkForNulls(keys);

    final Object[] convertedKeys = convertKeys(keys, binaryKeyTypes);
    if (convertedKeys == null && nullStrategy == NULL_STRATEGY.SKIP)
      return EMPTY_CURSOR;

    final EntryCollector sink = resultSetSink(keys, convertedKeys, limit);

    // NON COMPACTED INDEX, SEARCH IN ALL THE PAGES
    searchInNonCompactedIndex(convertedKeys, sink);

    final Set<IndexCursorEntry> entries = sink.entries();
    // A probe that found nothing answers with the shared empty cursor: a type with many buckets probes them all and all but one miss
    return entries.isEmpty() ? EMPTY_CURSOR : new TempIndexCursor(entries);
  }

  /**
   * The non-empty mutable pages of this index as they are now, for {@link #holdsNoEntryFor}: each with the view and the entry count
   * a lookup reads it through, and the position the last probe of the page ended at.
   */
  final class MutablePagesSnapshot {
    private final Binary[] buffers;
    private final int[]    counts;
    private final int[]    headerSizes;
    // the entry each page's last probe ended at: the next probe starts there. Probes of one commit run on one thread
    private final int[]    hints;
    private final int      size;

    private MutablePagesSnapshot() throws IOException {
      final int totalPages = getTotalPages();
      final Binary[] pageBuffers = new Binary[totalPages];
      final int[] pageCounts = new int[totalPages];
      final int[] pageHeaderSizes = new int[totalPages];
      final TransactionContext transaction = database.getTransaction();
      int n = 0;
      // NEWEST PAGE FIRST, as the walk of get()
      for (int p = totalPages - 1; p > -1; --p) {
        final BasePage page = transaction.getPageForAbsoluteReads(pageIds.get(p), pageSize);
        final int count = getCount(page);
        if (count < 1)
          continue;
        pageBuffers[n] = new Binary(page.slice());
        pageCounts[n] = count;
        pageHeaderSizes[n] = getHeaderSize(p);
        ++n;
      }
      this.buffers = pageBuffers;
      this.counts = pageCounts;
      this.headerSizes = pageHeaderSizes;
      this.hints = new int[totalPages];
      this.size = n;
    }

    /**
     * Whether an entry of page {@code i} has {@code convertedKeys} as its key: a search that starts at the entry the last probe of the
     * page ended at and doubles its step away from it, so the keys of a sorted batch cost a few comparisons each and a key anywhere
     * costs at most about twice a binary search.
     */
    private boolean pageHoldsKeyNearHint(final int i, final Object[] convertedKeys) {
      final Binary buffer = buffers[i];
      final int count = counts[i];
      final int start = headerSizes[i];
      final int hint = hints[i];

      int result = compareKey(buffer, start, convertedKeys, hint, count);
      if (result == 0)
        return true;

      int low;
      int high;
      if (result > 0) {
        // THE KEY IS HIGHER THAN THE ENTRY AT THE HINT: GALLOP UP
        low = hint + 1;
        high = count - 1;
        for (int step = 1; low <= high; step <<= 1) {
          final int probe = hint + step;
          if (probe > high)
            break;
          result = compareKey(buffer, start, convertedKeys, probe, count);
          if (result == 0) {
            hints[i] = probe;
            return true;
          }
          if (result < 0) {
            high = probe - 1;
            break;
          }
          low = probe + 1;
        }
      } else {
        // LOWER: GALLOP DOWN
        low = 0;
        high = hint - 1;
        for (int step = 1; low <= high; step <<= 1) {
          final int probe = hint - step;
          if (probe < low)
            break;
          result = compareKey(buffer, start, convertedKeys, probe, count);
          if (result == 0) {
            hints[i] = probe;
            return true;
          }
          if (result > 0) {
            low = probe + 1;
            break;
          }
          high = probe - 1;
        }
      }

      while (low <= high) {
        final int mid = (low + high) >>> 1;
        result = compareKey(buffer, start, convertedKeys, mid, count);
        if (result == 0) {
          hints[i] = mid;
          return true;
        }
        if (result > 0)
          low = mid + 1;
        else
          high = mid - 1;
      }
      // NOT HELD: THE NEXT KEY OF A SORTED BATCH LIES AT OR AFTER WHERE THIS ONE WOULD BE
      hints[i] = Math.min(low, count - 1);
      return false;
    }
  }

  MutablePagesSnapshot newPageSnapshot() throws IOException {
    return new MutablePagesSnapshot();
  }

  /**
   * Whether no page of this index, mutable or compacted, has an entry for {@code keys}: then {@link #get} answers nothing, and the
   * caller skips it. It is what the uniqueness check of a commit asks for every new key of every bucket index of a type, and it
   * answers from the pages alone: no result is built, and the mutable pages are those of the snapshot, taken once for all the keys.
   * The compacted series are read as {@link #get} reads them, bloom filters first.
   * <p>
   * False when a page has an entry for the key, a deletion marker included: {@link #get} then decides what survives. False too
   * for what this does not judge (a partial key), so that {@link #get} raises what it raises.
   *
   * @param pages the snapshot of this index the caller took, and may use while no other transaction writes its pages
   * @param keys  keys already read as the declared types, as {@link LSMTreeIndex#get} passes them on
   */
  boolean holdsNoEntryFor(final MutablePagesSnapshot pages, final Object[] keys) {
    try {
      checkForNulls(keys);

      final Object[] convertedKeys = convertKeys(keys, binaryKeyTypes);
      if (convertedKeys == null || convertedKeys.length != binaryKeyTypes.length)
        return false;

      for (int i = 0; i < pages.size; ++i)
        if (pages.pageHoldsKeyNearHint(i, convertedKeys)) {
          ++keyPresentProbes;
          return false;
        }

      if (subIndex != null) {
        final KeyPresenceSink sink = new KeyPresenceSink(convertedKeys);
        subIndex.searchInCompactedIndex(convertedKeys, sink);
        if (sink.isPresent()) {
          ++keyPresentProbes;
          return false;
        }
      }
      return true;
    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot probe the index '" + componentName + "'", e);
    }
  }

  /**
   * How many {@link #holdsNoEntryFor} probes found an entry of the key since this index was opened. Package-private: for tests only,
   * and exact only when the probes ran on one thread.
   */
  long getKeyPresentProbesForTesting() {
    return keyPresentProbes;
  }

  /**
   * Every value of a key, decoded into primitives with the deletion markers applied (issue #12458): see
   * {@link LSMTreeIndex#getPostings}.
   */
  public LSMTreeIndexPostings getPostings(final Object[] keys) throws IOException {
    checkForNulls(keys);

    final LSMTreeIndexPostings postings = new LSMTreeIndexPostings();
    final Object[] convertedKeys = convertKeys(keys, binaryKeyTypes);
    if (convertedKeys == null && nullStrategy == NULL_STRATEGY.SKIP)
      return postings;

    searchInNonCompactedIndex(convertedKeys, postingsSink(convertedKeys, postings));
    postings.resolve();
    return postings;
  }

  @Override
  public Map<String, Long> getStats() {
    final Map<String, Long> stats = new HashMap<>();
    stats.put("pages", (long) getTotalPages());
    stats.put("adjacentSteps", statsAdjacentSteps.get());
    return stats;
  }

  public void removeTempSuffix() {
    super.removeTempSuffix();
    if (subIndex != null)
      subIndex.removeTempSuffix();
  }

  protected LookupResult compareKey(final Binary currentPageBuffer, final int startIndexArray, final Object[] convertedKeys,
      final int mid, final int count, final int purpose) {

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

    // ITERATOR (purpose 2/3): `mid` is wherever the binary search converged inside the run of entries that compare
    // equal to the search key. Resolving that to the run's boundary is LSMTreeIndexAbstract.seekRunBoundary()'s job -
    // it is the only place holding the bracket the search narrowed, so the walk is a binary search there instead of a
    // linear one here, and it runs for FULL keys too rather than only for partial ones (#7611).

    // TODO: SET CORRECT VALUE POSITION FOR PARTIAL KEYS
    return new LookupResult(true, false, mid, new int[] { currentPageBuffer.position() });
  }

  public void setCurrentMutablePages(final int currentMutablePages) {
    this.currentMutablePages = currentMutablePages;
  }

  public int getCurrentMutablePages() {
    return currentMutablePages;
  }

  /**
   * How many single values the removals of this index read since it was opened (#11935): one per removal whose key's newest
   * entry holds exactly one value. Package-private: for tests only, and exact only when the removals ran on one thread.
   */
  long getRemoveValuesReadForTesting() {
    return removeValuesRead;
  }

  protected MutablePage createNewPage() throws IOException {
    // NEW FILE, CREATE HEADER PAGE
    final int txPageCounter = getTotalPages();

    final PageId pageId = new PageId(database, file.getFileId(), txPageCounter);
    final MutablePage currentPage = database.isTransactionActive() ?
        database.getTransaction().addPage(pageId, pageSize) :
        new MutablePage(new PageId(database, getFileId(), txPageCounter), pageSize);

    int pos = 0;
    pos += currentPage.writeInt(pos, currentPage.getMaxContentSize());
    pos += currentPage.writeInt(pos, 0); // ENTRIES COUNT
    pos += currentPage.writeByte(pos, (byte) 1); // MUTABLE PAGE
    pos += currentPage.writeInt(pos, 0); // COMPACTED PAGES

    if (txPageCounter == 0) {
      pos += currentPage.writeInt(pos, subIndex != null ? subIndex.getFileId() : -1); // SUB-INDEX FILE ID

      // Persist the STORAGE type, not the declared one: it is what the pages of THIS file are encoded with, and what
      // onAfterLoad has to honour so a pre-#5703 file keeps reading its fixed-width LINK keys.
      currentPage.writeByte(pos++, (byte) storageKeyTypes.length);
      for (int i = 0; i < storageKeyTypes.length; ++i)
        currentPage.writeByte(pos++, storageKeyTypes[i]);
    }

    ++currentMutablePages;

    return currentPage;
  }

  private void searchInNonCompactedIndex(final Object[] convertedKeys, final KeyLookupSink sink) throws IOException {
    // SEARCH FROM THE LAST PAGE BACK
    final int totalPages = getTotalPages();
    // ONE LOOKUP OF THE TRANSACTION OF THE THREAD, NOT ONE PER PAGE
    final TransactionContext transaction = database.getTransaction();

    for (int p = totalPages - 1; p > -1; --p) {
      // #10654: the PageId is the one this index handed out before, and the buffer is built only for a page that has entries
      final BasePage currentPage = transaction.getPageForAbsoluteReads(pageIds.get(p), pageSize);
      final int count = getCount(currentPage);

      if (count < 1)
        continue;

      final Binary currentPageBuffer = new Binary(currentPage.slice());

      if (!sink.onPage(currentPage, currentPageBuffer, count))
        return;
    }

    if (subIndex != null)
      // CONTINUE ON THE SUB-INDEX
      subIndex.searchInCompactedIndex(convertedKeys, sink);
  }

  protected void internalPut(final Object[] keys, final RID[] rids) {
    if (keys == null)
      throw new IllegalArgumentException("Keys parameter is null");

    if (database.getMode() == ComponentFile.MODE.READ_ONLY)
      throw new DatabaseIsReadOnlyException("Cannot update the index '" + componentName + "'");

    if (keys.length != binaryKeyTypes.length)
      throw new IllegalArgumentException("Cannot put an entry in the index with a partial key");

    checkForNulls(keys);

    final Object[] convertedKeys = convertKeys(keys, binaryKeyTypes);
    if (convertedKeys == null && nullStrategy == NULL_STRATEGY.SKIP)
      // SKIP THIS RECORD
      return;

    database.checkTransactionIsActive(database.isAutoTransaction());

    final int txPageCounter = getTotalPages();
    if (txPageCounter < 1)
      throw new IllegalArgumentException("Cannot update the index '" + componentName + "' because the file is invalid");

    int pageNum = txPageCounter - 1;

    try {
      MutablePage currentPage = database.getTransaction()
          .getPageToModify(new PageId(database, file.getFileId(), pageNum), pageSize, false);

      TrackableBinary currentPageBuffer = currentPage.getTrackable();

      int count = getCount(currentPage);

      final LookupResult result = lookupInPage(pageNum, count, currentPageBuffer, convertedKeys, 1);

      int keyValueFreePosition = getValuesFreePosition(currentPage);

      int keyIndex = result.found ? result.keyIndex + 1 : result.keyIndex;

      final Binary keyValueContent = database.getContext().getTemporaryBuffer1();

      int freeSpaceInPage = keyValueFreePosition - (getHeaderSize(pageNum) + (count * INT_SERIALIZED_SIZE));

      // WRITE KEY/VALUE PAIRS FIRST
      RID[] values = rids;
      do {
        int writtenValues = freeSpaceInPage - INT_SERIALIZED_SIZE > 0 ?
            writeEntryMultipleValues(keyValueContent, convertedKeys, values,
                freeSpaceInPage - INT_SERIALIZED_SIZE,
                currentPage.getMaxContentSize() - getHeaderSize(pageNum), currentPage.getPageId())
            : 0;

        boolean newPage = false;
        final boolean mutablePage = isMutable(currentPage);

        if (!mutablePage || writtenValues == 0) {
          if (mutablePage)
            setMutable(currentPage, false);

          // NO SPACE LEFT, CREATE A NEW PAGE
          newPage = true;

          currentPage = createNewPage();

          assert isMutable(currentPage);

          currentPageBuffer = currentPage.getTrackable();
          pageNum = currentPage.getPageId().getPageNumber();
          count = 0;
          keyIndex = 0;
          keyValueFreePosition = currentPage.getMaxContentSize();

          // WRITE THE KEY/VALUE CONTENT ON THE NEW PAGE
          freeSpaceInPage = keyValueFreePosition - (getHeaderSize(pageNum) + INT_SERIALIZED_SIZE);
          writtenValues = writeEntryMultipleValues(keyValueContent, convertedKeys, values, freeSpaceInPage,
              currentPage.getMaxContentSize() - getHeaderSize(pageNum), currentPage.getPageId());
        }

        keyValueFreePosition -= keyValueContent.size();

        // WRITE KEY/VALUE PAIR CONTENT
        currentPageBuffer.putByteArray(keyValueFreePosition, keyValueContent.toByteArray());

        final int startPos = getHeaderSize(pageNum) + (keyIndex * INT_SERIALIZED_SIZE);
        if (keyIndex < count)
          // NOT LAST KEY, SHIFT POINTERS TO THE RIGHT
          currentPageBuffer.move(startPos, startPos + INT_SERIALIZED_SIZE, (count - keyIndex) * INT_SERIALIZED_SIZE);

        currentPageBuffer.putInt(startPos, keyValueFreePosition);

        setCount(currentPage, count + 1);
        setValuesFreePosition(currentPage, keyValueFreePosition);

        // GUARDED ON THE REAL LOG LEVEL, NOT ON isDebugEnabled() - A FLAG NOTHING IN THE ENGINE TURNS ON (#9967): THE
        // Arrays.toString() ARGUMENTS ARE BUILT PER INDEX ENTRY
        if (LogManager.instance().isLoggable(this, Level.FINE))
          LogManager.instance().log(this, Level.FINE, "Put entry %s=%s in index '%s' (page=%s countInPage=%d newPage=%s thread=%d)",
              Arrays.toString(keys), Arrays.toString(rids), componentName, currentPage.getPageId(), count + 1, newPage,
              Thread.currentThread().threadId());

        if (writtenValues < values.length) {
          // NOT ALL THE VALUES HAVE BEEN WRITTEN, SPLIT THEM
          values = Arrays.copyOfRange(values, writtenValues, values.length);

          setMutable(currentPage, false);
          newPage = true;

          currentPage = createNewPage();

          assert isMutable(currentPage);

          currentPageBuffer = currentPage.getTrackable();
          pageNum = currentPage.getPageId().getPageNumber();
          count = 0;
          keyIndex = 0;
          keyValueFreePosition = currentPage.getMaxContentSize();

          // WRITE THE KEY/VALUE CONTENT ON THE NEW PAGE
          freeSpaceInPage = keyValueFreePosition - (getHeaderSize(pageNum) + INT_SERIALIZED_SIZE);
        } else
          // ALL THE VALUES HAVE BEEN WRITTEN
          break;

      } while (true);

    } catch (final IOException e) {
      throw new DatabaseOperationException(
          "Cannot index key '" + Arrays.toString(keys) + "' with value '" + Arrays.toString(rids) + "' in index '" + componentName
              + "'", e);
    }
  }

  protected void internalRemove(final Object[] keys, final Identifiable rid) {
    if (keys == null)
      throw new IllegalArgumentException("Keys parameter is null");

    if (database.getMode() == ComponentFile.MODE.READ_ONLY)
      throw new DatabaseIsReadOnlyException("Cannot update the index '" + componentName + "'");

    if (keys.length != binaryKeyTypes.length)
      throw new IllegalArgumentException("Cannot remove an entry in the index with a partial key");

    checkForNulls(keys);

    final Object[] convertedKeys = convertKeys(keys, binaryKeyTypes);
    if (convertedKeys == null && nullStrategy != NULL_STRATEGY.INDEX)
      return;

    database.checkTransactionIsActive(database.isAutoTransaction());

    final int txPageCounter = getTotalPages();

    if (txPageCounter < 1)
      throw new IllegalArgumentException("Cannot update the index '" + componentName + "' because the file is invalid");

    int pageNum = txPageCounter - 1;

    try {
      MutablePage currentPage = database.getTransaction()
          .getPageToModify(new PageId(database, file.getFileId(), pageNum), pageSize, false);

      assert isMutable(currentPage);

      TrackableBinary currentPageBuffer = currentPage.getTrackable();

      int count = getCount(currentPage);

      final RID removedRID = rid != null ? getRemovedRID(rid) : REMOVED_ENTRY_RID;

      // #11935: the marker goes after the last entry of the key's run, and the only thing the run is read for is to skip a
      // marker that would repeat the key's newest entry. Reading every value of the run for that (it used to) made each
      // removal cost the key's multiplicity, and removing every record of a shared key quadratic. The newest entry is
      // enough: a marker is always written as an entry of its own, so it is the newest entry exactly when nothing touched
      // the key since. An older marker of the same RID is not looked for: a second marker is harmless, because every reader
      // and the compaction apply markers as set operations in write order, and the skip was never exhaustive anyway (it
      // only ever looked at the last page).
      final LookupResult result = lookupInPage(pageNum, count, currentPageBuffer, convertedKeys, 0);
      int keyIndex = result.keyIndex;
      if (result.found) {
        final int startIndexArray = getHeaderSize(pageNum);
        final int lastOfRun = lastEntryOfRun(currentPageBuffer, startIndexArray, convertedKeys, count, result.keyIndex);
        keyIndex = lastOfRun + 1;

        final int entryPosition = currentPageBuffer.getInt(startIndexArray + (lastOfRun * INT_SERIALIZED_SIZE));
        currentPageBuffer.position(entryPosition);
        currentPageBuffer.position(entryPosition + getSerializedKeySize(currentPageBuffer, convertedKeys.length));
        final RID newest = readSoleEntryValue(currentPageBuffer);
        if (newest != null) {
          ++removeValuesRead;
          if (newest.equals(removedRID) || (newest.getBucketId() == REMOVED_ENTRY_RID.getBucketId()
              && newest.getPosition() == REMOVED_ENTRY_RID.getPosition()))
            // ALREADY DELETED BY THE NEWEST ENTRY OF THE KEY
            return;
        }
      }

      // WRITE KEY/VALUE PAIRS FIRST
      final Binary keyValueContent = database.getContext().getTemporaryBuffer1();
      writeEntrySingleValue(keyValueContent, keys, removedRID,
          currentPage.getMaxContentSize() - getHeaderSize(pageNum));

      int keyValueFreePosition = getValuesFreePosition(currentPage);

      boolean newPage = false;

      final boolean mutablePage = isMutable(currentPage);

      if (!mutablePage || keyValueFreePosition - (getHeaderSize(pageNum) + (count * INT_SERIALIZED_SIZE) + INT_SERIALIZED_SIZE)
          < keyValueContent.size()) {
        // NO SPACE LEFT, CREATE A NEW PAGE
        if (mutablePage)
          setMutable(currentPage, false);

        newPage = true;

        currentPage = createNewPage();

        assert isMutable(currentPage);

        currentPageBuffer = currentPage.getTrackable();
        pageNum = currentPage.getPageId().getPageNumber();
        count = 0;
        keyIndex = 0;
        keyValueFreePosition = currentPage.getMaxContentSize();
      }

      keyValueFreePosition -= keyValueContent.size();

      // WRITE KEY/VALUE PAIR CONTENT
      currentPageBuffer.putByteArray(keyValueFreePosition, keyValueContent.toByteArray());

      final int startPos = getHeaderSize(pageNum) + (keyIndex * INT_SERIALIZED_SIZE);
      if (keyIndex < count)
        // NOT LAST KEY, SHIFT POINTERS TO THE RIGHT
        currentPageBuffer.move(startPos, startPos + INT_SERIALIZED_SIZE, (count - keyIndex) * INT_SERIALIZED_SIZE);

      currentPageBuffer.putInt(startPos, keyValueFreePosition);

      setCount(currentPage, count + 1);
      setValuesFreePosition(currentPage, keyValueFreePosition);

      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance()
            .log(this, Level.FINE, "Put removed entry %s=%s (original=%s) in index '%s' (page=%s countInPage=%d newPage=%s)", null,
                Arrays.toString(keys), removedRID, rid, componentName, currentPage.getPageId(), count + 1, newPage);

    } catch (final IOException e) {
      throw new DatabaseOperationException(
          "Cannot index key '" + Arrays.toString(keys) + "' with value '" + rid + "' in index '" + componentName + "'", e);
    }
  }

  protected RID getRemovedRID(final Identifiable record) {
    final RID rid = record.getIdentity();
    return new RID((rid.getBucketId() + 2) * -1, rid.getPosition());
  }
}
