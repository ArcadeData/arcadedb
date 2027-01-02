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

import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.NullIndexKeyException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.SourceText;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;

import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.RidHashSet;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

import static com.arcadedb.database.Binary.BYTE_SERIALIZED_SIZE;
import static com.arcadedb.database.Binary.INT_SERIALIZED_SIZE;

/**
 * Abstract class for LSM-based indexes. The first page contains 2 bytes to store key and value types. The pages are populated from the head of the page
 * with the pointers to the pair key/value that starts from the tail. A page is full when there is no space between the head
 * (key pointers) and the tail (key/value pairs).
 * <br>
 * When a page is full, another page is created, waiting for a compaction.
 * <br>
 * HEADER ROOT PAGE (1st) = [offsetFreeKeyValueContent(int:4),numberOfEntries(int:4),mutable(boolean:1),compactedPageNumberOfSeries(int:4),subIndexFileId(int:4),numberOfKeys(byte:1),keyType(byte:1)*]
 * <br>
 * HEADER Nst PAGE        = [offsetFreeKeyValueContent(int:4),numberOfEntries(int:4),mutable(boolean:1),compactedPageNumberOfSeries(int:4)]
 * <p>
 * <p>
 * The page content size and available space API are not valid in the index pages, because the whole page is used from start to end.
 */
public abstract class LSMTreeIndexAbstract extends PaginatedComponent {
  public enum NULL_STRATEGY {ERROR, SKIP, INDEX}

  public static final int DEF_PAGE_SIZE = 262_144;
  /** The entries of a page read to learn how many values an entry of it holds, see {@link #sampleValues} */
  private static final int RANGE_ESTIMATE_SAMPLES = 4;
  public final        RID REMOVED_ENTRY_RID;

  protected static final LSMTreeIndexCompacted.LookupResult LOWER     = new LSMTreeIndexCompacted.LookupResult(false, true, 0,
      null);
  protected static final LSMTreeIndexCompacted.LookupResult HIGHER    = new LSMTreeIndexCompacted.LookupResult(false, true, 0,
      null);
  protected static final byte                               valueType = BinaryTypes.TYPE_COMPRESSED_RID;

  private static final TimeZone UTC = TimeZone.getTimeZone("UTC");

  // the shapes numberTextKind() tells a key text apart by, see there
  /** The text is none of the shapes below. */
  private static final int NOT_A_NUMBER    = 0;
  /** {@code -?digits}: the canonical text of a whole number. */
  private static final int WHOLE_NUMBER    = 1;
  /** {@code -?digits.digits}: the canonical text of a fraction, and what Java writes for a double or a decimal of a moderate size. */
  private static final int DECIMAL_NUMBER  = 2;
  /** {@code -?digits[.digits](e|E)[+|-]digits}: what Java writes for a double or a decimal of an extreme size. */
  private static final int EXPONENT_NUMBER = 3;

  protected       LSMTreeIndex     mainIndex;
  protected final BinaryComparator comparator;
  protected final BinarySerializer serializer;
  protected final boolean          unique;
  protected       Type[]           keyTypes;
  /**
   * Binary type DECLARED by the schema for each key column. This is what {@link #getBinaryKeyTypes()} reports outward,
   * what every typed comparison and key coercion uses, and what a caller's key is narrowed to. Use
   * {@link #storageKeyTypes} for anything that touches the bytes on a page.
   */
  protected       byte[]           binaryKeyTypes;
  /**
   * Binary type actually WRITTEN on the page for each key column. It differs from {@link #binaryKeyTypes} only for
   * LINK columns - see {@link BinaryTypes#getIndexStorageType(byte)} - and is persisted in the page-0 header, so each
   * file keeps whatever encoding it was created with (#5703).
   * <p>
   * The remapping is safe for an ORDERED index because the LSM tree never compares raw key bytes: {@code compareKey}
   * and {@code compareKeys} deserialize both operands and compare typed values, so key order is
   * {@link RID#compareTo}'s and is unaffected by how many bytes the RID took on the page. (The one byte-level
   * comparison, {@code comparator.compareBytes}, is the {@code TYPE_STRING} fast path, which no LINK column reaches.)
   * <p>
   * NOTE for anyone reading the HASH implementation alongside this one: the same two concepts are named the other
   * way round there. {@code HashIndexBucket.binaryKeyTypes} is the ON-PAGE encoding and its {@code declaredKeyTypes}
   * is the schema type. Here {@code binaryKeyTypes} keeps its original meaning - the schema type, which is what
   * {@link #getBinaryKeyTypes()} has always reported - and the on-page encoding is this new field. Both classes
   * report the schema type outward; only the field names disagree.
   */
  protected       byte[]           storageKeyTypes;
  protected       boolean[]        caseInsensitiveKeys;
  protected       NULL_STRATEGY    nullStrategy       = NULL_STRATEGY.SKIP;
  protected final AtomicLong       statsAdjacentSteps = new AtomicLong();

  /**
   * When true, each posting value is serialized as {@code compressedRID + tf(varint) + docLength(varint)} instead of just the
   * RID, and is deserialized into a {@link FullTextPostingRID}. Used exclusively by full-text indexes configured with BM25 similarity.
   * Defaults to false so every other LSM index keeps the byte-identical RID-only format.
   * <p>
   * NOTE: this flag is NOT stored in the page header; it is set from the persisted schema (similarity = BM25) during the
   * single-threaded schema load, before the index serves any query or compaction is scheduled - so the write happens-before any
   * concurrent reader. The schema and index files must therefore stay consistent: reading a BM25 index's pages with the flag off
   * (or vice-versa) would misinterpret the value bytes. In normal operation schema and index files travel together.
   * <p>
   * volatile: set once (single writer) but read on every read/write path, possibly from other threads; the visibility guarantee
   * avoids a reader seeing a stale {@code false} and misparsing the value bytes. Private: accessed by subclasses only through
   * {@link #isStoreTermFrequency()} / {@link #setStoreTermFrequency(boolean)}.
   */
  private volatile boolean         storeTermFrequency = false;

  protected static class LookupResult {
    public final boolean found;
    public final boolean outside;
    public final int     keyIndex;
    public final int[]   valueBeginPositions;

    public LookupResult(final boolean found, final boolean outside, final int keyIndex, final int[] valueBeginPositions) {
      this.found = found;
      this.outside = outside;
      this.keyIndex = keyIndex;
      this.valueBeginPositions = valueBeginPositions;
    }
  }

  /**
   * Called at creation time.
   */
  protected LSMTreeIndexAbstract(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath, final String ext, final ComponentFile.MODE mode, final Type[] keyTypes,
      final int pageSize, final int version, final NULL_STRATEGY nullStrategy) throws IOException {
    super(database, name, filePath, ext, mode, pageSize, version);

    if (nullStrategy == null)
      throw new IllegalArgumentException("Index null strategy is null");

    if (keyTypes == null || keyTypes.length == 0)
      throw new IllegalArgumentException("Key types empty");

    this.mainIndex = mainIndex;
    this.serializer = database.getSerializer();
    this.comparator = serializer.getComparator();
    this.unique = unique;
    this.keyTypes = keyTypes;

    this.binaryKeyTypes = new byte[keyTypes.length];
    this.storageKeyTypes = new byte[keyTypes.length];
    for (int i = 0; i < keyTypes.length; i++) {
      this.binaryKeyTypes[i] = keyTypes[i].getBinaryType();
      this.storageKeyTypes[i] = BinaryTypes.getIndexStorageType(this.binaryKeyTypes[i]);
    }

    this.nullStrategy = nullStrategy;
    REMOVED_ENTRY_RID = new RID(-1, -1L);
  }

  /**
   * Called at cloning time. The STORAGE types are what travels between the components of one index: a new file that
   * belongs to an index already on disk (a compacted sub-index, or the mutable a split creates) must keep encoding
   * keys the way the existing files do, so it inherits them instead of re-deriving them from the schema. The null strategy
   * travels the same way (#9717): it is not in any file header, the schema reads it back from the mutable component, so a
   * new component left on the field default would silently turn an ERROR or INDEX index into a SKIP one, in memory and in
   * schema.json, at the first compaction.
   */
  protected LSMTreeIndexAbstract(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath, final String ext, final Type[] keyTypes, final byte[] storageKeyTypes,
      final int pageSize, final int version, final NULL_STRATEGY nullStrategy) throws IOException {
    super(database, name, filePath, TEMP_EXT + ext, ComponentFile.MODE.READ_WRITE, pageSize, version);
    if (nullStrategy == null)
      throw new IllegalArgumentException("Index null strategy is null");

    // The same refusal the creation constructor makes: a clone is what a compaction writes to disk and ships to the
    // replicas, so empty key types copied here would turn one broken instance into a broken file (issue #10046)
    if (storageKeyTypes == null || storageKeyTypes.length == 0)
      throw new IllegalArgumentException("Key types empty");

    this.mainIndex = mainIndex;
    this.serializer = database.getSerializer();
    this.comparator = serializer.getComparator();
    this.unique = unique;
    this.keyTypes = keyTypes;
    this.storageKeyTypes = storageKeyTypes;
    this.binaryKeyTypes = declaredKeyTypes(storageKeyTypes);
    this.nullStrategy = nullStrategy;
    REMOVED_ENTRY_RID = new RID(-1, -1L);
  }

  /**
   * Called at load time (1st page only).
   */
  protected LSMTreeIndexAbstract(final LSMTreeIndex mainIndex, final DatabaseInternal database, final String name,
      final boolean unique, final String filePath, final int id, final ComponentFile.MODE mode, final int pageSize,
      final int version) throws IOException {
    super(database, name, filePath, id, mode, pageSize, version);
    this.mainIndex = mainIndex;
    this.serializer = database.getSerializer();
    this.comparator = serializer.getComparator();
    this.unique = unique;
    REMOVED_ENTRY_RID = new RID(-1, -1L);
  }

  /**
   * @param purpose 0 = exists, 1 = retrieve, 2 = ascending iterator, 3 = descending iterator
   */
  protected abstract LookupResult compareKey(final Binary currentPageBuffer, final int startIndexArray,
      final Object[] convertedKeys, int mid, final int count, final int purpose);

  public PaginatedComponent getPaginatedComponent() {
    return this;
  }

  public boolean isUnique() {
    return unique;
  }

  public int getFileId() {
    return file.getFileId();
  }

  public NULL_STRATEGY getNullStrategy() {
    return nullStrategy;
  }

  @Override
  public String toString() {
    return componentName + "(" + getFileId() + ")";
  }

  public Type[] getKeyTypes() {
    return keyTypes;
  }

  public byte[] getBinaryKeyTypes() {
    return binaryKeyTypes;
  }

  /**
   * The binary type each key column is encoded with ON THE PAGE. Only the components of this index need it; every
   * outward consumer wants {@link #getBinaryKeyTypes()}, which reports what the schema declared.
   */
  byte[] getStorageKeyTypes() {
    return storageKeyTypes;
  }

  /**
   * Recovers the DECLARED types from the storage types a page header persisted. A header written before #5703
   * declares {@code TYPE_RID} and maps to itself, which is what keeps an existing index reading its fixed-width keys.
   */
  static byte[] declaredKeyTypes(final byte[] storageKeyTypes) {
    final byte[] declared = new byte[storageKeyTypes.length];
    for (int i = 0; i < storageKeyTypes.length; i++)
      declared[i] = BinaryTypes.getIndexDeclaredType(storageKeyTypes[i]);
    return declared;
  }

  public boolean isDeletedEntry(final RID rid) {
    return rid.getBucketId() < 0;
  }

  /**
   * The LSMTreeIndex this component belongs to. For a compacted sub-index loaded from disk it is null until
   * the owning mutable index claims it while reading its header (SUB-INDEX FILE ID): a compacted component
   * still unclaimed AFTER the schema load is an orphan left behind by an interrupted compaction.
   */
  public LSMTreeIndex getMainIndex() {
    return mainIndex;
  }

  public void drop() throws IOException {
    if (database.isOpen()) {
      database.getPageManager().deleteFile(database, file.getFileId());
      database.getFileManager().dropFile(file.getFileId());
      database.getSchema().getEmbedded().removeFile(file.getFileId());
    } else {
      if (!new File(file.getFilePath()).delete())
        LogManager.instance().log(this, Level.WARNING, "Error on deleting index file '%s'", null, file.getFilePath());
    }
  }

  public Map<String, Long> getStats() {
    final Map<String, Long> stats = new HashMap<>();
    stats.put("pages", (long) getTotalPages());
    return stats;
  }

  @Override
  public Object getMainComponent() {
    return mainIndex;
  }

  /**
   * The part of an index file name a compaction keeps when it names the replacement file {@code <base>_<nanoTime>}: the
   * name without its trailing {@code _<digits>} stamp. A file with no stamp - a MANUAL index is created under exactly the
   * name its creator chose, which may hold no underscore at all or a non-numeric tail like {@code Manual_Idx} - keeps
   * its whole name instead of losing a tail that was never a stamp (issue #9434).
   */
  public static String compactionBaseName(final String fileName) {
    final int last_ = fileName.lastIndexOf('_');
    if (last_ < 1 || last_ == fileName.length() - 1)
      return fileName;
    // The stamp is a System.nanoTime(), which may be negative: its origin is arbitrary
    final int firstDigit = fileName.charAt(last_ + 1) == '-' ? last_ + 2 : last_ + 1;
    if (firstDigit == fileName.length())
      return fileName;
    for (int i = firstDigit; i < fileName.length(); i++)
      if (!Character.isDigit(fileName.charAt(i)))
        return fileName;
    return fileName.substring(0, last_);
  }

  /**
   * Checks if all the key values are NULL.
   */
  public static boolean isKeyNull(final Object[] keys) {
    if (keys == null)
      return true;

    for (int i = 0; i < keys.length; ++i)
      if (keys[i] != null)
        return false;

    return true;
  }

  /**
   * Lookups for an entry in the index by using dichotomy search.
   *
   * @param purpose 0 = exists, 1 = retrieve, 2 = ascending iterator, 3 = descending iterator
   *
   * @return LookupResult object, never null
   */
  protected LookupResult lookupInPage(final int pageNum, final int count, final Binary currentPageBuffer,
      final Object[] convertedKeys, final int purpose) {
    if (binaryKeyTypes.length == 0)
      throw new IllegalArgumentException("No key types found");

    if (convertedKeys.length > binaryKeyTypes.length)
      throw new IllegalArgumentException(
          "key is composed of " + convertedKeys.length + " items, while the index defined " + binaryKeyTypes.length + " items");

    if ((purpose == 0 || purpose == 1) && convertedKeys.length != binaryKeyTypes.length)
      throw new IllegalArgumentException(
          "key is composed of " + convertedKeys.length + " items, while the index defined " + binaryKeyTypes.length + " items");

    if (count == 0)
      // EMPTY, NOT FOUND
      return new LookupResult(false, true, 0, null);

    int low = 0;
    int high = count - 1;

    final int startIndexArray = getHeaderSize(pageNum);

    LookupResult result;

    // CHECK THE BOUNDARIES FIRST (LOWER THAN THE FIRST)
    result = compareKey(currentPageBuffer, startIndexArray, convertedKeys, low, count, purpose);
    if (result == LOWER) {
      if (purpose == 2)
        // BROWSE ASCENDING
        return new LookupResult(false, false, low, new int[] { currentPageBuffer.position() });

      return new LookupResult(false, true, low, null);
    } else if (result != HIGHER)
      return seekRunBoundary(currentPageBuffer, startIndexArray, convertedKeys, count, purpose, result, low, high);

    // CHECK THE BOUNDARIES FIRST (HIGHER THAN THE LAST)
    result = compareKey(currentPageBuffer, startIndexArray, convertedKeys, high, count, purpose);
    if (result == HIGHER) {
      if (purpose == 3)
        // BROWSE DESCENDING
        return new LookupResult(false, false, high, new int[] { currentPageBuffer.position() });

      return new LookupResult(false, true, count, null);
    } else if (result != LOWER)
      return seekRunBoundary(currentPageBuffer, startIndexArray, convertedKeys, count, purpose, result, low, high);

    int mid;
    while (low <= high) {
      mid = (low + high) >>> 1;

      result = compareKey(currentPageBuffer, startIndexArray, convertedKeys, mid, count, purpose);

      if (result == HIGHER)
        low = mid + 1;
      else if (result == LOWER)
        high = mid - 1;
      else
        // INVARIANT HELD BY THE LOOP: every entry below `low` compares HIGHER and every entry above `high` compares
        // LOWER, so the whole run of entries equal to the search key lies inside [low, high].
        return seekRunBoundary(currentPageBuffer, startIndexArray, convertedKeys, count, purpose, result, low, high);
    }

    if (purpose == 3) {
      return new LookupResult(false, false, high, null);
    }

    return new LookupResult(false, false, low, null);
  }

  /**
   * Moves an ITERATOR landing point (purpose 2 or 3) from wherever the binary search converged to the boundary of the
   * RUN of entries that compare EQUAL to the search key, in the direction the scan is about to travel: the FIRST entry
   * of the run when ascending, the LAST when descending. Any other purpose is returned untouched.
   * <p>
   * #7611: a run is not a partial-key curiosity. A page holds one entry per TRANSACTION that wrote the key - each
   * commit appends its own {@code (key, rids)} entry instead of merging into the previous one - so runs under a FULL
   * key are the normal state of every non-unique index built by batched loading. {@link LSMTreeIndexUnderlyingPageCursor}
   * merges a key group FORWARD from where the cursor is parked, so an ascending scan that starts in the middle of a run
   * never sees the entries before it: an inclusive lower bound lost {@code floor((k-1)/2)} of the rows equal to the
   * bound for a run of {@code k}, while the unindexed scan over the same rows stayed correct. Resolving the boundary
   * only for partial keys - which is what the {@code compareKey()} overrides used to do - covered the composite-prefix
   * case (#6592, #6694) and left the far more common full-key one open.
   * <p>
   * Entries in a page are sorted, so "compares equal to the search key" is a contiguous block and its edge can be
   * searched for, rather than walked to one entry at a time as {@link #findFirstEntryOfSameKey} has to do for purpose 1
   * (which needs every position in the run, not just its edge). The search GALLOPS outward from the landing point in
   * doubling strides before bisecting, so it costs ONE comparison when there is no run at all - by far the most common
   * case, and the one a plain bisection over the caller's bracket would charge {@code O(log page-entries)} for - and
   * {@code O(log k)} for a run of {@code k}, never more.
   * <p>
   * Deliberately NOT gated on {@code unique}: a unique index can still own a run, because {@code remove()} appends a
   * tombstone entry rather than mutating in place, so a key deleted and re-inserted across two transactions has two
   * entries on the page like any other. Skipping the resolution there would lose the older one exactly as it was lost
   * for non-unique keys.
   */
  private LookupResult seekRunBoundary(final Binary currentPageBuffer, final int startIndexArray, final Object[] convertedKeys,
      final int count, final int purpose, final LookupResult match, final int low, final int high) {
    if (purpose != 2 && purpose != 3)
      return match;

    final int matched = match.keyIndex;

    // The run cannot extend past the matched entry on the side the scan is LEAVING, so only the other side is searched,
    // and only as far as the bracket the caller narrowed.
    final int boundary = purpose == 2 ?
        runEdge(currentPageBuffer, startIndexArray, convertedKeys, count, matched, -1, low) :
        runEdge(currentPageBuffer, startIndexArray, convertedKeys, count, matched, 1, high);
    if (boundary == matched)
      return match;

    statsAdjacentSteps.addAndGet(Math.abs(boundary - matched));

    // Re-read the entry the scan will actually start from, so the reported position describes IT and not whichever
    // entry the search above compared last.
    compareKey(currentPageBuffer, startIndexArray, convertedKeys, boundary, count);

    return new LookupResult(true, false, boundary, new int[] { currentPageBuffer.position() });
  }

  /**
   * The index of the LAST entry of the run of entries that compare equal to {@code convertedKeys}, given {@code matched},
   * any entry of that run. This is where a write appends its entry for the key, after every older one. Galloping, as
   * {@link #seekRunBoundary} does, so it costs {@code O(log k)} key comparisons for a run of {@code k} entries instead of
   * the walk of {@link #findLastEntryOfSameKey} (issue #11935).
   */
  protected int lastEntryOfRun(final Binary currentPageBuffer, final int startIndexArray, final Object[] convertedKeys,
      final int count, final int matched) {
    return runEdge(currentPageBuffer, startIndexArray, convertedKeys, count, matched, 1, count - 1);
  }

  /**
   * The furthest entry, in direction {@code step} (-1 or 1) and no further than {@code limit}, of the run of entries that
   * compare equal to {@code convertedKeys} and contain {@code matched}.
   */
  private int runEdge(final Binary currentPageBuffer, final int startIndexArray, final Object[] convertedKeys, final int count,
      final int matched, final int step, final int limit) {
    if (matched == limit)
      // already at the edge of the bracket: there is nowhere for the run to extend to
      return matched;

    // GALLOP outward in doubling strides. `good` is an index known to compare equal, `bad` one known not to - or, when
    // the gallop reaches the bracket's edge without finding a mismatch, the virtual index one past it, which the
    // bisection below never probes because it only ever probes strictly between the two.
    int good = matched;
    int bad = limit + step;
    int distance = 1;
    while (true) {
      final int probe = matched + (step * distance);
      if (step < 0 ? probe < limit : probe > limit)
        break;

      if (compareKey(currentPageBuffer, startIndexArray, convertedKeys, probe, count) != 0) {
        bad = probe;
        break;
      }

      good = probe;
      distance <<= 1;
    }

    // BISECT what the last stride jumped over. Each round probes strictly between `good` and `bad`, so the gap shrinks
    // every time and the loop ends with them adjacent - `good` being the furthest entry of the run in this direction.
    while (Math.abs(bad - good) > 1) {
      final int probe = good + ((bad - good) / 2);

      if (compareKey(currentPageBuffer, startIndexArray, convertedKeys, probe, count) == 0)
        good = probe;
      else
        bad = probe;
    }
    return good;
  }

  protected void writeEntrySingleValue(final Binary buffer, final Object[] keys, final Object rid, final int pageUsableSpace) {
    buffer.clear();
    writeKeys(buffer, keys);
    writeEntryValue(buffer, rid);

    if (buffer.size() > pageUsableSpace)
      throw new ValidationException(
          "Key/value size (" + FileUtils.getSizeAsString(buffer.size()) + ") is too big to fit in a single page ("
              + FileUtils.getSizeAsString(pageUsableSpace) + "). Define the index with larger pages");
  }

  /**
   * Serializes the key plus as many of {@code rids} as fit into the scratch {@code buffer} and returns how many values were
   * written (0 if not even a single value fits). The caller decides what to do with a partial/zero result (e.g. flush the current
   * page and retry on a fresh one).
   * <p>
   * INVARIANT (relied upon by {@link LSMTreeIndexCompacted#appendDuringCompaction}): this method writes ONLY to {@code buffer}
   * (the scratch {@code keyValueContent}); it never touches any database page. So when it returns a partial or zero count, no
   * bytes have been committed to a page and the caller can safely move this key to a new page without orphaning data on the old
   * one. Keep this true if refactoring - the compaction continuation-page fix depends on it.
   */
  protected int writeEntryMultipleValues(final Binary buffer, final Object[] keys, Object[] rids, final int availableSpaceInPage,
      final int pageUsableSpace, final PageId pageId) {
    Object[] values = rids;
    // Termination invariant: each iteration either breaks (all values written),
    // returns (single value still doesn't fit), or strictly shrinks `values` via
    // Arrays.copyOf(values, written) where written < values.length. Therefore the
    // loop runs at most O(rids.length) times.
    do {
      buffer.clear();
      writeKeys(buffer, keys);

      // A value the index cannot hold is refused as the caller's (#14927): a plain IndexException is a server fault on every protocol
      if (buffer.size() > pageUsableSpace)
        throw new ValidationException("Key size (" + FileUtils.getSizeAsString(buffer.size()) + ") is too big to fit in a single page ("
            + FileUtils.getSizeAsString(pageUsableSpace) + "). Define the index with larger pages");

      final int written = writeEntryValues(buffer, values, availableSpaceInPage);
      if (written == values.length)
        // ALL ENTRIES WRITTEN
        break;

      if (values.length <= 1)
        return 0;

      LogManager.instance()
          .log(this, Level.FINE, "Cannot fit %d values in index page %s, saving only %d values",
              values.length, pageId, written);

      // NOT ENOUGH SPACE: Split the array with the max number of values that fit in the page
      final int prevLen = values.length;
      values = Arrays.copyOf(values, written);
      assert values.length < prevLen : "writeEntryMultipleValues must shrink values each iteration to terminate";

    } while (true);

    return values.length;
  }

  /**
   * Reads the keys and returns the serialized size.
   */
  protected int getSerializedKeySize(final Binary buffer, final int keyLength) {
    final int startsAt = buffer.position();
    for (int keyIndex = 0; keyIndex < keyLength; ++keyIndex) {
      final boolean notNull = version < 1 || buffer.getByte() == 1;
      if (notNull)
        // Keys are serialized in clear (see writeKeys): read them back without decryption.
        serializer.deserializeValue(database, buffer, storageKeyTypes[keyIndex], null, false);
    }

    return buffer.position() - startsAt;
  }

  /**
   * Only floating point and decimal keys can compare equal and still take a different number of bytes (0f and -0f, 1.5 and 1.50);
   * every other type serializes equal values to equal bytes, so a run of them needs no per-entry measuring.
   */
  private boolean keySizeMayVaryAmongEqualKeys() {
    for (final byte type : binaryKeyTypes)
      if (type == BinaryTypes.TYPE_FLOAT || type == BinaryTypes.TYPE_DOUBLE || type == BinaryTypes.TYPE_DECIMAL)
        return true;
    return false;
  }

  /**
   * The position of the value area of every entry in {@code [firstKeyPos, lastKeyPos]}, a run of entries that compare equal to
   * the search key. Entries of one run compare EQUAL, which is not the same as being serialized with the same number of bytes: a
   * numeric key is stored as a variable-length number, so 0f and -0f (one key to the comparator) take 1 and 5 bytes (issue #9033).
   * The key size of {@code mid}, which the caller already measured, is reused for that entry and every other one is measured on
   * its own, so applying one entry's key size to the whole run no longer lands a value position in the middle of an entry.
   */
  protected int[] valuePositionsOfRun(final Binary currentPageBuffer, final int startIndexArray, final int keyLength,
      final int firstKeyPos, final int lastKeyPos, final int mid, final int midKeySerializedSize) {
    final int[] positions = new int[lastKeyPos - firstKeyPos + 1];
    final boolean sizeMayVary = keySizeMayVaryAmongEqualKeys();
    for (int i = firstKeyPos; i <= lastKeyPos; ++i) {
      final int entryPos = currentPageBuffer.getInt(startIndexArray + (i * INT_SERIALIZED_SIZE));
      if (i == mid || !sizeMayVary)
        positions[i - firstKeyPos] = entryPos + midKeySerializedSize;
      else {
        currentPageBuffer.position(entryPos);
        positions[i - firstKeyPos] = entryPos + getSerializedKeySize(currentPageBuffer, keyLength);
      }
    }
    return positions;
  }

  protected Object[] convertKeys(final Object[] keys, final byte[] keyTypes) {
    // Declared-type narrowing AND case-insensitive folding both happen here; this layers only the disk-storage
    // byte[]-for-String probe encoding on top, so a case-insensitive String is never folded twice.
    final Object[] convertedKeys = convertKeysToDeclaredTypes(keys, keyTypes);
    if (convertedKeys == null)
      return null;

    // IN PLACE, into the array convertKeysToDeclaredTypes just allocated: no caller of THIS method keeps the narrowed
    // form, so there is nothing to preserve and nothing to gain from a second array on an index get/put/remove.
    return encodeStrings(convertedKeys, convertedKeys);
  }

  /**
   * Layers only the disk-storage {@code byte[]}-for-{@code String} probe encoding on top of keys ALREADY narrowed by
   * {@link #convertKeysToDeclaredTypes}, into a NEW array so the narrowed one survives untouched.
   * <p>
   * For the one caller that needs BOTH forms of the same bound - {@code LSMTreeIndexCursor}, which seeds
   * {@code lookupInPage} with the encoded form and compares deserialized keys against the narrowed one. It used to
   * build them independently, which ran the declared-type narrowing and the collation folding twice over every
   * component of every bound on every seek (issue #7840). Everything else goes through {@link #convertKeys}, which
   * needs no copy.
   *
   * @param declaredTypeKeys keys already narrowed to the index's declared types, or {@code null}
   *
   * @return a new array with each {@code String} component encoded, or {@code null} when the input is
   * {@code null} itself
   */
  protected static Object[] encodeKeysForPageProbe(final Object[] declaredTypeKeys) {
    if (declaredTypeKeys == null)
      return null;

    return encodeStrings(declaredTypeKeys, new Object[declaredTypeKeys.length]);
  }

  /**
   * Writes each component of {@code source} into {@code target}, encoding the {@code String} ones the way the pages
   * store them. {@code target} may BE {@code source}, which is how {@link #convertKeys} avoids a second array.
   */
  private static Object[] encodeStrings(final Object[] source, final Object[] target) {
    for (int i = 0; i < source.length; ++i)
      // OPTIMIZATION: ALWAYS CONVERT STRINGS TO BYTE[]
      target[i] = source[i] instanceof String string ? string.getBytes(DatabaseFactory.getDefaultCharset()) : source[i];

    return target;
  }

  /**
   * Narrows each bound component to the property's declared Java type (e.g. the numeric {@code String} literal
   * {@code "15"} to {@code Integer} for an {@code INTEGER} column) and applies the same case-insensitive
   * collation folding as {@link #convertKeys}, WITHOUT that method's additional disk-storage-oriented
   * {@code String}-to-{@code byte[]} probe encoding.
   * <p>
   * That {@code byte[]} encoding exists only to seed {@code lookupInPage}'s (and the compacted series'
   * equivalent) own raw-bytes binary search within a page - every OTHER place a bound is compared against an
   * already-deserialized key needs this narrower conversion instead (#5932): a full page-entry deserialization
   * ({@code PageIterator.getKeys()}) hands back the plain declared-type value, e.g. a {@code String}, never a
   * {@code byte[]}, and so does {@code TransactionIndexContext}'s in-flight overlay (written by the record-save
   * path, not through this index's own {@code convertKeys}) - both already case-folded for a case-insensitive
   * property, since {@code LSMTreeIndex.put()} writes them through {@code convertKeys()}. Comparing either
   * against a {@code byte[]} bound either throws - inside {@code TransactionIndexContext.ComparableKey.compareTo},
   * which dispatches purely on the runtime class of both operands and has no {@code byte[]}-vs-{@code String}
   * case - or silently miscompares, since {@link com.arcadedb.serializer.BinaryComparator}'s {@code TYPE_STRING}
   * branch falls back to comparing against a {@code byte[]}'s generic {@code Object.toString()} instead of its
   * content; comparing against an un-folded bound would independently miscompare a mixed-case literal by plain
   * byte order (e.g. {@code 'F'} 0x46 vs {@code 'f'} 0x66).
   */
  protected Object[] convertKeysToDeclaredTypes(final Object[] keys, final byte[] keyTypes) {
    if (keys == null)
      return null;

    final LSMTreeIndex main = mainIndex;
    final String typeName = main != null ? main.getTypeName() : null;
    final List<String> propertyNames = main != null ? main.getPropertyNames() : null;
    final Object[] convertedKeys = new Object[keys.length];
    for (int i = 0; i < keys.length; ++i) {
      if (keys[i] == null)
        continue;

      // convertIndexKeyOrNull(), not convert(): the keys reaching here are whatever the records hold, and on a
      // schemaless property (a Cypher label, say) that can include a date the type this index settled on cannot
      // read. Such a row indexes under a null key and the build carries on; refusing it would make one heterogeneous
      // record fail CREATE INDEX outright (issue #8090, which made convert() itself strict). NOT convertOrNull():
      // that would extend the same mercy to every other mismatch, silently indexing a non-numeric string under a
      // null LONG key where it has always failed the build.
      convertedKeys[i] = convertKey(database, keys[i], keyTypes[i], typeName, propertyNames, i);
      if (main != null)
        convertedKeys[i] = main.getSubMillisKeys().toStoredKey(convertedKeys[i], keyTypes[i], main);

      if (convertedKeys[i] instanceof String string && caseInsensitiveKeys != null && i < caseInsensitiveKeys.length
          && caseInsensitiveKeys[i])
        convertedKeys[i] = string.toLowerCase(Locale.ROOT);
    }
    return convertedKeys;
  }

  /**
   * The keys as an older build wrote them, or null when it wrote them the same way. On a property nothing declares, two builds
   * keyed a value by the text Java gives it where {@link #convertKeysToDeclaredTypes} now writes a canonical text, and an index
   * they wrote keeps those entries until it is rebuilt, so a seek, a removal and a uniqueness check look under both texts:
   * <ul>
   * <li>a floating point or decimal number, by {@code toString()} before #9132 (26.9.1): {@code 1.0}, {@code -0.0},
   * {@code 1.0E300} where the canonical key is {@code 1}, {@code 0} and the plain digits (issue #12233);</li>
   * <li>a list, by {@code List.toString()} before #11615: {@code [1.5, 2.0]} where the canonical key is {@code [1.5, 2]}
   * (issue #12160).</li>
   * </ul>
   * The old text is rebuilt with {@link Type#convertIndexKeyOrNull} to STRING, which still turns a list or a number into the text
   * those builds wrote (pinned by {@code LSMTreeIndexLegacyKeysTest} and the {@code UndeclaredIndexLegacy*} tests, which write the old
   * text by hand: a change of that conversion turns them red instead of silently ending the lookups of the old entries). Arrays have
   * no old text to look under: those builds keyed an array by its identity text
   * ({@code [I@1b6d3586}), which differs for every array instance, so no seek ever found such an entry.
   *
   * @param keys          the keys as the caller gave them, before any conversion: the list or the number itself
   * @param convertedKeys the same keys after {@link #convertKeysToDeclaredTypes}, as the index stores them today
   *
   * @return a copy of {@code convertedKeys} with each key that had an old text replaced by that text, or null when no key had one
   */
  Object[] legacyKeys(final Object[] keys, final Object[] convertedKeys) {
    if (keys == null || convertedKeys == null)
      return null;
    Object[] legacyKeys = null;
    for (int i = 0; i < keys.length && i < convertedKeys.length; ++i) {
      final Object key = keys[i];
      if (!(key instanceof Collection || key instanceof Double || key instanceof Float || key instanceof BigDecimal)
          || binaryKeyTypes[i] != BinaryTypes.TYPE_STRING || !isKeyedAsUndeclared(i))
        continue;
      // a list read from untyped text is the list here, as in convertKeysToDeclaredTypes: an older build wrote the text of its
      // elements, never the text a client sent it as (issue #12711)
      Object legacyKey = Type.convertIndexKeyOrNull(database,
          key instanceof SourceText && key instanceof Collection<?> collection ? new ArrayList<>(collection) : key, String.class);
      if (legacyKey instanceof String string && caseInsensitiveKeys != null && i < caseInsensitiveKeys.length
          && caseInsensitiveKeys[i])
        legacyKey = string.toLowerCase(Locale.ROOT);
      if (legacyKey == null || legacyKey.equals(convertedKeys[i]))
        continue;
      if (legacyKeys == null)
        legacyKeys = convertedKeys.clone();
      legacyKeys[i] = legacyKey;
    }
    return legacyKeys;
  }

  /**
   * Whether converted keys can be the canonical key of a value an older build keyed another way ({@link #legacyKeys}): a STRING key
   * of a property nothing declares that reads as a list ({@code [1.5, 2]}) or as the canonical text of a number ({@code 1},
   * {@code 2.5}). Answers without loading anything, so that a caller holding only converted keys loads the record they came from only
   * when it can matter: a date, a version, an address or any other text that is no list and no number loads nothing.
   */
  boolean mayBeCanonicalKeyOfLegacyValue(final Object[] convertedKeys) {
    if (convertedKeys == null)
      return false;
    for (int i = 0; i < convertedKeys.length && i < binaryKeyTypes.length; ++i)
      if (binaryKeyTypes[i] == BinaryTypes.TYPE_STRING && convertedKeys[i] instanceof String string
          && (isListText(string) || numberTextKind(string) != NOT_A_NUMBER) && isKeyedAsUndeclared(i))
        return true;
    return false;
  }

  /**
   * Whether a STRING given as a key on a property nothing declares can be spelled as an older build spelled the key of a list or a
   * number ({@link #legacyKeys}), so that an entry such a build wrote for that list or number is under it too (PR #12166 review).
   * Those spellings differ from the canonical ones by a decimal point or an exponent ({@code 1.0}, {@code -0.0}, {@code 1.0E300},
   * {@code 2.500}, {@code [1.5, 2.0]}), and are the text Java gives a number or a list: {@code 3.1.4}, {@code 10.0.0.1}, a timestamp or
   * {@code 1.5 kg} are none of them. Answers without loading anything.
   */
  boolean maySpellALegacyKey(final Object[] keys, final Object[] convertedKeys) {
    if (keys == null || convertedKeys == null)
      return false;
    for (int i = 0; i < keys.length && i < convertedKeys.length && i < binaryKeyTypes.length; ++i) {
      if (!(keys[i] instanceof CharSequence) || binaryKeyTypes[i] != BinaryTypes.TYPE_STRING
          || !(convertedKeys[i] instanceof String string))
        continue;
      final boolean spellsOne;
      if (isListText(string))
        spellsOne = string.indexOf('.') >= 0 || string.indexOf('e') >= 0 || string.indexOf('E') >= 0;
      else {
        final int kind = numberTextKind(string);
        spellsOne = kind == DECIMAL_NUMBER || kind == EXPONENT_NUMBER;
      }
      if (spellsOne && isKeyedAsUndeclared(i))
        return true;
    }
    return false;
  }

  /** Whether a key text is the text of a list: the one {@code List.toString()} writes and {@link Type#canonicalListKey} keeps. */
  private static boolean isListText(final String text) {
    return text.length() > 1 && text.charAt(0) == '[' && text.charAt(text.length() - 1) == ']';
  }

  /**
   * The shape of a key text that is a number as Java writes one ({@code Double.toString}, {@code BigDecimal.toString}) or as
   * {@link Type#canonicalNumberKey} does: {@link #WHOLE_NUMBER}, {@link #DECIMAL_NUMBER}, {@link #EXPONENT_NUMBER}, or
   * {@link #NOT_A_NUMBER} for any other text. One pass, no allocation.
   */
  private static int numberTextKind(final String text) {
    final int length = text.length();
    int i = length > 0 && text.charAt(0) == '-' ? 1 : 0;
    final int integerStart = i;
    while (i < length && isAsciiDigit(text.charAt(i)))
      ++i;
    if (i == integerStart)
      return NOT_A_NUMBER;
    int kind = WHOLE_NUMBER;
    if (i < length && text.charAt(i) == '.') {
      final int fractionStart = ++i;
      while (i < length && isAsciiDigit(text.charAt(i)))
        ++i;
      if (i == fractionStart)
        return NOT_A_NUMBER;
      kind = DECIMAL_NUMBER;
    }
    if (i < length && (text.charAt(i) == 'e' || text.charAt(i) == 'E')) {
      ++i;
      if (i < length && (text.charAt(i) == '+' || text.charAt(i) == '-'))
        ++i;
      final int exponentStart = i;
      while (i < length && isAsciiDigit(text.charAt(i)))
        ++i;
      if (i == exponentStart)
        return NOT_A_NUMBER;
      kind = EXPONENT_NUMBER;
    }
    return i == length ? kind : NOT_A_NUMBER;
  }

  private static boolean isAsciiDigit(final char c) {
    return c >= '0' && c <= '9';
  }

  /**
   * One key converted to the key type of an index, the same for the LSM_TREE and the HASH index (issue #14794). On a STRING key of
   * a property whose values keep their own types (a list or a map with no declared item type, a Cypher property nothing declares),
   * one number is one key whatever type it was written with (issue #8993), and so are the numbers in a list or an array, nested
   * ones too: [1.0] and [1] are one key (issue #11578). The cheap type tests come before the schema lookup.
   */
  public static Object convertKey(final DatabaseInternal database, final Object key, final byte keyType, final String typeName,
      final List<String> propertyNames, final int keyIndex) {
    if (keyType == BinaryTypes.TYPE_STRING) {
      if ((key instanceof Double || key instanceof Float || key instanceof BigDecimal) && isKeyedAsUndeclared(database, typeName,
          propertyNames, keyIndex))
        return Type.canonicalNumberKey(key);
      if ((key instanceof Collection || key.getClass().isArray()) && isKeyedAsUndeclared(database, typeName, propertyNames, keyIndex))
        return Type.canonicalListKey(key);
    }
    return convertToKeyType(database, key, keyType);
  }

  /** One key converted to the class of its key type and nothing more: what {@link #convertKey} does to any key but a STRING. */
  public static Object convertToKeyType(final DatabaseInternal database, final Object key, final byte keyType) {
    final Object day = dayOfTextKey(database, key, keyType);
    if (day != null)
      return day;
    final Object converted = Type.convertIndexKeyOrNull(database, key, BinaryTypes.getClassFromType(keyType));
    return switch (keyType) {
      case BinaryTypes.TYPE_DATETIME, BinaryTypes.TYPE_DATETIME_SECOND, BinaryTypes.TYPE_DATETIME_MICROS, BinaryTypes.TYPE_DATETIME_NANOS ->
          inUtc(converted);
      default -> converted;
    };
  }

  /**
   * Issue #16391.
   * <p>
   * The key of a text looked up in, or written to, a DATE key held as a {@code java.util.Date} or a {@code Calendar}: the day the
   * text names ({@link Type#dateDayOfTextOrNull}), which is the key a record written with the same text is stored under. Converted
   * with no property, as every other key is, the text was the midnight of the default time zone of the JVM: off UTC it equalled no
   * key, and a range bound stood before or after the midnight the keys are. Only a text is read so: a key that is a date already
   * keeps its time of day, and 10:00 of a day finds no record ({@link #toWrittenKey}).
   *
   * @return the key, or null when this is no such key or the text is no date, which is converted as any other key is
   */
  public static Object dayOfTextKey(final DatabaseInternal database, final Object key, final byte keyType) {
    if (keyType != BinaryTypes.TYPE_DATE || !(key instanceof String text))
      return null;
    final Class<?> keyClass = BinaryTypes.getClassFromType(keyType);
    if (keyClass != Date.class && keyClass != Calendar.class)
      return null;
    final Date day = Type.dateDayOfTextOrNull(database, text);
    if (day == null || keyClass == Date.class)
      return day;
    final Calendar utc = new GregorianCalendar(UTC);
    utc.setTimeInMillis(day.getTime());
    return utc;
  }

  /**
   * A DATETIME is stored as an instant, with no zone. In the zone it was sent with, the key of an INSERT did not equal the key that an
   * UPDATE of the same transaction removes, and the old entry stayed in the index.
   */
  private static Object inUtc(final Object dateTime) {
    if (dateTime instanceof ZonedDateTime zoned)
      return zoned.withZoneSameInstant(ZoneOffset.UTC);
    if (!(dateTime instanceof Calendar calendar))
      return dateTime;
    final Calendar utc = new GregorianCalendar(UTC);
    utc.setTimeInMillis(calendar.getTimeInMillis());
    return utc;
  }

  /**
   * Issue #16356.
   * <p>
   * The key a write stores for a converted one: a DATE is stored as its UTC day, so a key that keeps the time of day or the zone it was
   * given does not equal the one read back from the record. Not part of {@link #convertToKeyType}, which also converts the keys of a
   * lookup: cut there, 10:00 of a day would find the records of that day. Answers a new object when it changes something, never the
   * caller's one modified.
   */
  public static Object toWrittenKey(final Object convertedKey, final byte keyType) {
    if (keyType != BinaryTypes.TYPE_DATE)
      return convertedKey;
    if (convertedKey instanceof LocalDateTime dateTime)
      return dateTime.toLocalDate().atStartOfDay();
    if (!(convertedKey instanceof Date || convertedKey instanceof Calendar))
      return convertedKey;

    final long day = DateUtils.dateToEpochDays(convertedKey);
    if (day < -DateUtils.MAX_DATE_DAY_COUNT)
      // the midnight of its day is before the first instant the class can hold
      return convertedKey;
    final long midnight = day * DateUtils.MS_IN_A_DAY;
    if (convertedKey instanceof Date date)
      // a subclass (java.sql.Timestamp) has an equals() of its own
      return date.getClass() == Date.class && date.getTime() == midnight ? date : new Date(midnight);
    final Calendar utc = new GregorianCalendar(UTC);
    utc.setTimeInMillis(midnight);
    return utc;
  }

  /** Whether a converted DATE key is an instant that is no midnight UTC, which no stored DATE equals. */
  public static boolean hasTimeOfDay(final Object convertedKey) {
    return switch (convertedKey) {
      case Date date -> Math.floorMod(date.getTime(), DateUtils.MS_IN_A_DAY) != 0;
      case Calendar calendar -> Math.floorMod(calendar.getTimeInMillis(), DateUtils.MS_IN_A_DAY) != 0;
      case LocalDateTime dateTime -> !dateTime.toLocalTime().equals(LocalTime.MIDNIGHT);
      case null, default -> false;
    };
  }

  /** {@link #toWrittenKey(Object, byte)} for every key of {@code convertedKeys}, in place. */
  static Object[] toWrittenKeys(final Object[] convertedKeys, final byte[] keyTypes) {
    if (convertedKeys != null)
      for (int i = 0; i < convertedKeys.length && i < keyTypes.length; ++i)
        convertedKeys[i] = toWrittenKey(convertedKeys[i], keyTypes[i]);
    return convertedKeys;
  }

  /** {@link #isKeyedAsUndeclared(DatabaseInternal, String, List, int)} for a key of this index. */
  private boolean isKeyedAsUndeclared(final int keyIndex) {
    final LSMTreeIndex main = mainIndex;
    return main != null && isKeyedAsUndeclared(database, main.getTypeName(), main.getPropertyNames(), keyIndex);
  }

  /**
   * Whether the i-th key of an index, which the caller knows to be a STRING one, is the key of a property nothing declares: its values
   * keep their own types, see {@link #convertKey}. A property declared with any type but STRING counts too: an index built over that
   * declaration would have its key type, so this one was built while the property was undeclared. Its entries are spelled one way
   * whether the property is declared or not, or declaring it a FLOAT, and lifting that declaration again, each hid the entries written
   * before (issue #15553).
   */
  public static boolean isKeyedAsUndeclared(final DatabaseInternal database, final String typeName,
      final List<String> propertyNames, final int keyIndex) {
    if (typeName == null || propertyNames == null || keyIndex >= propertyNames.size())
      return false;
    final DocumentType type = database.getSchema().getTypeOrNull(typeName);
    if (type == null)
      return false;
    final Property property = type.getPolymorphicPropertyIfExists(propertyNames.get(keyIndex));
    return property == null || property.getType() != Type.STRING;
  }

  /**
   * Whether an index has a STRING key over a property declared with another type. A build before #15553 wrote the numbers and the lists
   * of such a key under their Java text ("2.0"), whatever the entry of the index in the schema says of its keys: see
   * {@link LSMTreeIndex#CANONICAL_DECLARED_KEYS}.
   */
  public static boolean hasTextKeyOfTypedProperty(final DocumentType type, final List<String> propertyNames, final byte[] keyTypes) {
    if (type == null || propertyNames == null || keyTypes == null)
      return false;
    for (int i = 0; i < keyTypes.length && i < propertyNames.size(); ++i)
      if (keyTypes[i] == BinaryTypes.TYPE_STRING) {
        final Property property = type.getPolymorphicPropertyIfExists(propertyNames.get(i));
        if (property != null && property.getType() != Type.STRING)
          return true;
      }
    return false;
  }

  /** The bounds of a range as a page is probed with them, null for an open side. */
  record ProbeRange(Object[] lower, boolean lowerInclusive, Object[] upper, boolean upperInclusive) {
  }

  ProbeRange probeRange(final Object[] lowerKeys, final boolean lowerInclusive, final Object[] upperKeys, final boolean upperInclusive) {
    return new ProbeRange(encodeKeysForPageProbe(convertKeysToDeclaredTypes(lowerKeys, binaryKeyTypes)), lowerInclusive,
        encodeKeysForPageProbe(convertKeysToDeclaredTypes(upperKeys, binaryKeyTypes)), upperInclusive);
  }

  /**
   * How many of the first {@code count} entries of a page come before a bound: those lower than {@code keys}, and those equal to it
   * too when {@code afterEqual}.
   */
  protected int entriesBefore(final int pageNumber, final int count, final Binary pageBuffer, final Object[] keys,
      final boolean afterEqual) {
    // purpose 2 lands on the first entry not lower than the key, purpose 3 on the last one not higher
    final LookupResult result = lookupInPage(pageNumber, count, pageBuffer, keys, afterEqual ? 3 : 2);
    if (afterEqual)
      return result.outside ? 0 : result.keyIndex + 1;
    return result.outside ? count : result.keyIndex;
  }

  /** The values the entries of {@code page} in {@code range} hold. */
  protected long estimateRangeInPage(final BasePage page, final ProbeRange range) {
    final int count = getCount(page);
    if (count < 1)
      return 0L;
    final int pageNumber = page.getPageId().getPageNumber();
    final Binary buffer = new Binary(page.slice());
    final int from = range.lower() != null ? entriesBefore(pageNumber, count, buffer, range.lower(), !range.lowerInclusive()) : 0;
    final int to = range.upper() != null ? entriesBefore(pageNumber, count, buffer, range.upper(), range.upperInclusive()) : count;
    if (to <= from)
      return 0L;
    // The null keys lead the page, and any number of records can share one, in a unique index too: they are counted apart, or a
    // sample of them would stand for the other keys
    final int nulls = from == 0 && getNullStrategy() == NULL_STRATEGY.INDEX ?
        Math.min(to, entriesBefore(pageNumber, count, buffer, new Object[binaryKeyTypes.length], true)) : 0;
    final int firstValue = Math.max(from, nulls);
    return sampleValues(pageNumber, buffer, 0, nulls)
        + (unique ? to - firstValue : sampleValues(pageNumber, buffer, firstValue, to));
  }

  /** The values held by the entries of a page from {@code from} to {@code to}, excluded, by the average of a few of them. */
  private long sampleValues(final int pageNumber, final Binary buffer, final int from, final int to) {
    final int entries = to - from;
    if (entries < 1)
      return 0L;
    final int samples = Math.min(entries, RANGE_ESTIMATE_SAMPLES);
    long values = 0L;
    for (int i = 0; i < samples; i++) {
      getKeyInPagePosition(pageNumber, buffer, from + (int) ((long) i * entries / samples));
      // the key leaves the buffer on the number of values of its entry
      values += (int) serializer.deserializeValue(database, buffer, BinaryTypes.TYPE_INT, null);
    }
    return values * entries / samples;
  }

  protected Object[] getPageKeyRange(final BasePage currentPage) {
    final Binary currentPageBuffer = new Binary(currentPage.slice());
    final Object[] min = getKeyInPagePosition(currentPage.getPageId().getPageNumber(), currentPageBuffer, 0);

    final int count = getCount(currentPage);

    if (count > 1)
      return new Object[] { min, getKeyInPagePosition(currentPage.getPageId().getPageNumber(), currentPageBuffer, count - 1) };
    else
      return new Object[] { min, min };
  }

  protected Object[] getKeyInPagePosition(final int pageNum, final Binary currentPageBuffer, final int position) {
    final int startIndexArray = getHeaderSize(pageNum);
    final int contentPos = currentPageBuffer.getInt(startIndexArray + (position * INT_SERIALIZED_SIZE));
    currentPageBuffer.position(contentPos);

    final Object[] key = new Object[binaryKeyTypes.length];

    for (int keyIndex = 0; keyIndex < binaryKeyTypes.length; ++keyIndex) {
      final boolean notNull = version < 1 || currentPageBuffer.getByte() == 1;
      if (notNull)
        // Keys are serialized in clear (see writeKeys): read them back without decryption.
        key[keyIndex] = serializer.deserializeValue(database, currentPageBuffer, storageKeyTypes[keyIndex], null, false);
      else
        key[keyIndex] = null;
    }

    return key;
  }

  protected int compareKey(final Binary currentPageBuffer, final int startIndexArray, final Object[] keys, final int mid,
      final int count) {
    final int contentPos = currentPageBuffer.getInt(startIndexArray + (mid * INT_SERIALIZED_SIZE));
    if (contentPos < startIndexArray + (count * INT_SERIALIZED_SIZE))
      throw new IndexException("Internal error: invalid content position " + contentPos + " is < of " + (startIndexArray + (count
          * INT_SERIALIZED_SIZE)));

    currentPageBuffer.position(contentPos);

    int result = 0;
    for (int keyIndex = 0; keyIndex < keys.length; ++keyIndex) {
      // GET THE KEY
      final Object key = keys[keyIndex];

      final boolean notNull = version < 1 || currentPageBuffer.getByte() == 1;
      if (!notNull) {
        if (key == null)
          // BOTH NULL
          continue;
        else
          return 1;
      }

      if (key == null)
        return -1;

      result = compareKeyComponent(key, keyIndex, currentPageBuffer);
      if (result != 0)
        break;
    }

    return result;
  }

  /**
   * Compares one non-null component of a search key with the non-null stored component the buffer is positioned on, and
   * leaves the buffer past it. Every comparison of a page search goes through here (one per bisection step, plus the walk
   * of a run of equal keys), so the common key types never box the stored value (#13021).
   */
  private int compareKeyComponent(final Object key, final int keyIndex, final Binary currentPageBuffer) {
    final byte keyType = binaryKeyTypes[keyIndex];
    if (keyType == BinaryTypes.TYPE_STRING)
      // OPTIMIZATION: SPECIAL CASE, LAZY EVALUATE BYTE PER BYTE THE STRING
      return comparator.compareBytes((byte[]) key, currentPageBuffer);

    // OPTIMIZATION: A LONG/INTEGER KEY IS READ AS A PRIMITIVE, NOT BOXED PER COMPARISON. THIS IS EXACTLY WHAT THE GENERIC
    // PATH BELOW COMPUTES FOR THESE TYPES (THE SAME VARINT, COMPARED BY VALUE); ANY OTHER KEY CLASS KEEPS THE GENERIC
    // PATH AND ITS WIDENING RULES
    if (keyType == BinaryTypes.TYPE_LONG && storageKeyTypes[keyIndex] == BinaryTypes.TYPE_LONG && key instanceof Long longKey)
      return Long.compare(longKey, currentPageBuffer.getNumber());
    if (keyType == BinaryTypes.TYPE_INT && storageKeyTypes[keyIndex] == BinaryTypes.TYPE_INT && key instanceof Integer intKey)
      return Integer.compare(intKey, (int) currentPageBuffer.getNumber());

    // Keys are serialized in clear (see writeKeys): read them back without decryption. The bytes are read with the
    // STORAGE type and the resulting value compared under the DECLARED one, which is what makes the compressed RID
    // encoding order-preserving: only the number of bytes changes, never the value the comparator sees.
    final Object keyValue = serializer.deserializeValue(database, currentPageBuffer, storageKeyTypes[keyIndex], null, false);
    return comparator.compare(key, keyType, keyValue, keyType);
  }

  protected int getHeaderSize(final int pageNum) {
    int size = INT_SERIALIZED_SIZE + INT_SERIALIZED_SIZE + BYTE_SERIALIZED_SIZE + INT_SERIALIZED_SIZE;
    if (pageNum == 0)
      // storageKeyTypes, not binaryKeyTypes: this sizes what page 0 actually persists. The two arrays always have
      // the same length, so this is a readability fix, not a behaviour change.
      size += INT_SERIALIZED_SIZE + BYTE_SERIALIZED_SIZE + storageKeyTypes.length;

    return size;
  }

  public static int compareKeys(final BinaryComparator comparator, final byte[] keyTypes, final Object[] keys1,
      final Object[] keys2) {
    final int minKeySize = Math.min(keys1.length, keys2.length);

    for (int k = 0; k < minKeySize; ++k) {
      final int result = comparator.compare(keys1[k], keyTypes[k], keys2[k], keyTypes[k]);
      if (result < 0)
        return -1;
      else if (result > 0)
        return 1;
    }
    return 0;
  }

  private int writeEntryValues(final Binary buffer, final Object[] values, final int availableSpaceInPage) {
    // WRITE NUMBER OF VALUES
    serializer.serializeValue(database, buffer, BinaryTypes.TYPE_INT, values.length);

    // WRITE VALUES
    for (int i = 0; i < values.length; ++i) {
      serializer.serializeValue(database, buffer, valueType, values[i]);
      if (storeTermFrequency)
        writeTermFrequency(buffer, values[i]);
      // Overflow check AFTER the whole i-th entry (RID + optional tf/docLength varints) is in the buffer: the entry is written as
      // a unit, never split. On overflow we return i (= i complete entries the caller may keep), but the buffer now physically
      // holds i+1 entries' bytes. That trailing entry is harmless: callers re-serialize from scratch (writeEntryMultipleValues
      // clears the buffer and rewrites the kept subset before committing to a page), so the over-written bytes are discarded.
      if (buffer.size() > availableSpaceInPage)
        return i;
    }
    return values.length;
  }

  private void writeEntryValue(final Binary buffer, final Object value) {
    // WRITE NUMBER OF VALUES
    serializer.serializeValue(database, buffer, BinaryTypes.TYPE_INT, 1);

    // WRITE VALUES
    serializer.serializeValue(database, buffer, valueType, value);
    if (storeTermFrequency)
      writeTermFrequency(buffer, value);
  }

  /**
   * Appends the BM25 per-posting statistics (term frequency and document length) right after the serialized RID. Values that are
   * not {@link FullTextPostingRID} (e.g. deletion markers and compacted root-page pointers) carry no statistics and are written as
   * zeroes so the on-disk layout stays uniform and symmetric with {@link #readEntryValues(Binary)}.
   * <p>
   * Alignment invariant: a given index instance writes and reads every page - leaf <i>and</i> compacted root - with the same
   * {@link #storeTermFrequency} flag, so the two zero varints written here for a root-page pointer are always consumed back by
   * {@link #readEntryValue(Binary)}. The pointer is reconstructed as a {@code FullTextPostingRID(tf=0, docLength=0)} (its bucket id
   * is non-negative), but the compacted-root read path uses only its position (the target page number), so this is harmless.
   */
  private void writeTermFrequency(final Binary buffer, final Object value) {
    if (value instanceof FullTextPostingRID posting) {
      buffer.putUnsignedNumber(posting.getTf());
      buffer.putUnsignedNumber(posting.getDocLength());
    } else {
      buffer.putUnsignedNumber(0);
      buffer.putUnsignedNumber(0);
    }
  }

  protected RID[] readEntryValues(final Binary buffer) {
    final int items = (int) serializer.deserializeValue(database, buffer, BinaryTypes.TYPE_INT, null);

    final RID[] rids = new RID[items];

    for (int i = 0; i < rids.length; ++i)
      rids[i] = readEntryValue(buffer);

    return rids;
  }

  /**
   * The value of an entry that holds exactly one, or null when it holds several. Reads the value count and, only for a
   * single-value entry, that one value: a removal marker is always written alone ({@link #writeEntrySingleValue}), so this
   * tells whether an entry is a marker without deserializing the values of a multi-value put (issue #11935).
   */
  protected RID readSoleEntryValue(final Binary buffer) {
    final int items = (int) serializer.deserializeValue(database, buffer, BinaryTypes.TYPE_INT, null);
    return items == 1 ? readEntryValue(buffer) : null;
  }

  private void readEntryValues(final Binary buffer, final List<RID> list) {
    final int items = (int) serializer.deserializeValue(database, buffer, BinaryTypes.TYPE_INT, null);

    for (int i = 0; i < items; ++i)
      list.add(readEntryValue(buffer));
  }

  /**
   * Reads a single posting value, reconstructing a {@link FullTextPostingRID} when {@link #storeTermFrequency} is enabled so full-text
   * scoring can read the term frequency and document length back from the cursor without an extra lookup.
   */
  private RID readEntryValue(final Binary buffer) {
    final RID rid = (RID) serializer.deserializeValue(database, buffer, valueType, null);
    if (!storeTermFrequency)
      return rid;

    // The tf/docLength varints are present for every stored value, so they must always be read to keep the buffer aligned.
    // Narrowed to int: tf and docLength are token counts within one document, so they fit comfortably in a (signed) int - a
    // document with > ~2.1 billion analyzed tokens is not representable and the FullTextPostingRID constructor would reject the
    // wrapped-negative value. If postings ever need to carry a larger statistic, widen these to long here and at the write side.
    final int tf = (int) buffer.getUnsignedNumber();
    final int docLength = (int) buffer.getUnsignedNumber();
    // Deletion markers (negative bucket id) carry no real statistics; keep them as a plain RID so nothing downstream mistakes a
    // marker for a scorable posting (the marker's tf/docLength are 0 and are discarded here).
    if (rid.getBucketId() < 0)
      return rid;
    return new FullTextPostingRID(database, rid.getBucketId(), rid.getPosition(), tf, docLength);
  }

  protected List<RID> readAllValuesFromResult(final Binary currentPageBuffer, final LookupResult result) {
    final List<RID> allValues = new ArrayList<>();
    for (int i = 0; i < result.valueBeginPositions.length; ++i) {
      currentPageBuffer.position(result.valueBeginPositions[i]);
      readEntryValues(currentPageBuffer, allValues);
    }
    return allValues;
  }

  protected int getCount(final BasePage currentPage) {
    return currentPage.readInt(INT_SERIALIZED_SIZE);
  }

  protected void setCount(final MutablePage currentPage, final int newCount) {
    currentPage.writeInt(INT_SERIALIZED_SIZE, newCount);
  }

  /**
   * Verifies that the keys physically stored in a page are in non-decreasing order according to the comparator the
   * lookup uses. Every page of an LSM index (mutable page, compacted leaf, compacted root) is a sorted array, so a
   * violation means the page was written under a different key order than the one the reader applies: the binary
   * search then stops short of the matching range (rows silently missing from a lookup) or lands on an unrelated one
   * (foreign rows returned). Indexes written before #5321 - where the string seek compared bytes as signed while the
   * rest of the engine compared them unsigned - are left in exactly this state when a key holds multi-byte UTF-8
   * characters, and they stay wrong after an upgrade until they are rebuilt.
   *
   * @return the number of violations found (only the first {@code maxProblems} are described in {@code problems})
   */
  protected int checkKeyOrderInPage(final BasePage page, final int count, final List<String> problems, final int maxProblems) {
    if (count < 2)
      return 0;

    final int pageNumber = page.getPageId().getPageNumber();
    final Binary pageBuffer = new Binary(page.slice());

    int violations = 0;
    try {
      Object[] previous = getKeyInPagePosition(pageNumber, pageBuffer, 0);
      for (int i = 1; i < count; ++i) {
        final Object[] current = getKeyInPagePosition(pageNumber, pageBuffer, i);
        // A null component has no defined position in the comparator, so a pair holding one is not evidence of disorder.
        if (!hasNull(previous) && !hasNull(current) && compareKeys(comparator, binaryKeyTypes, previous, current) > 0) {
          ++violations;
          if (problems != null && problems.size() < maxProblems)
            problems.add(
                "page " + pageNumber + " entry " + i + ": key " + Arrays.toString(current) + " is stored after the greater key "
                    + Arrays.toString(previous) + " (the physical key order does not match the current comparator)");
        }
        previous = current;
      }
    } catch (final Exception e) {
      ++violations;
      if (problems != null && problems.size() < maxProblems)
        problems.add("page " + pageNumber + ": keys cannot be read (" + e.getMessage() + ")");
    }

    return violations;
  }

  private static boolean hasNull(final Object[] keys) {
    for (int i = 0; i < keys.length; ++i)
      if (keys[i] == null)
        return true;
    return false;
  }

  /**
   * Walks every page of this component checking the physical key order (see
   * {@link #checkKeyOrderInPage(BasePage, int, List, int)}). It reads the whole index, so it belongs to CHECK
   * DATABASE and not to the open path, which uses the bounded check on the compacted root pages instead.
   */
  public List<String> checkKeyOrder(final int maxProblems) {
    final List<String> problems = new ArrayList<>();
    final int totalPages = getCheckablePages();

    for (int pageNumber = 0; pageNumber < totalPages && problems.size() < maxProblems; ++pageNumber) {
      try {
        final BasePage page = database.getPageManager()
            .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, true);
        checkKeyOrderInPage(page, getCount(page), problems, maxProblems);
      } catch (final Exception e) {
        problems.add("page " + pageNumber + " cannot be read (" + e.getMessage() + ")");
      }
    }

    return problems;
  }

  /**
   * Number of pages {@link #checkKeyOrder(int)} may inspect. By default every physical page, but
   * components whose readers see only a published subset (the compacted sub-index, whose in-flight
   * compaction pages are flushed before page 0's counter announces them) narrow it to match reader
   * visibility, so the check never mistakes a not-yet-published page for corruption.
   */
  protected int getCheckablePages() {
    return getTotalPages();
  }

  public void setStoreTermFrequency(final boolean storeTermFrequency) {
    this.storeTermFrequency = storeTermFrequency;
  }

  public boolean isStoreTermFrequency() {
    return storeTermFrequency;
  }

  protected boolean isMutable(final BasePage currentPage) {
    return currentPage.readByte(INT_SERIALIZED_SIZE + INT_SERIALIZED_SIZE) == 1;
  }

  /**
   * True when the page reads as one that was never written (issue #14428): the free position of its values, the first integer of
   * the page, is 0. Every page of an index file is created with {@code getMaxContentSize()} there and only moves down to the end of
   * its header, so the file has no never-written holes, and a page that reads as blank means the storage returned zeros for a region
   * that held data.
   * <p>
   * The version is NOT a criterion: a zero image copied into a new file by the swap of a compaction takes a version there, and the
   * last data page of every compacted series is written with version 0 (only the root page of a series is versioned by
   * {@link LSMTreeIndexCompactedStreamWriter#finishSeries}).
   */
  protected boolean isBlankPage(final BasePage currentPage) {
    return getValuesFreePosition(currentPage) == 0;
  }

  protected void setMutable(final MutablePage currentPage, final boolean mutable) {
    currentPage.writeByte(INT_SERIALIZED_SIZE + INT_SERIALIZED_SIZE, (byte) (mutable ? 1 : 0));
  }

  protected void checkForNulls(final Object[] keys) {
    checkForNulls(nullStrategy, mainIndex.getTypeName(), mainIndex.getPropertyNames(), keys);
  }

  /**
   * Refuses a key with a null component when the strategy is ERROR. Shared with the hash index so both report the same message.
   */
  public static void checkForNulls(final NULL_STRATEGY nullStrategy, final String typeName, final List<String> propertyNames,
      final Object[] keys) {
    if (nullStrategy != NULL_STRATEGY.ERROR)
      return;

    if (keys != null)
      for (int i = 0; i < keys.length; ++i)
        if (keys[i] == null)
          throw new NullIndexKeyException(
              "Indexed key " + typeName + propertyNames + " cannot be NULL (" + Arrays.toString(keys) + ")");
  }

  /**
   * What a lookup of one key does with each page the read path hands it. The walk feeds the pages newest first at every level
   * (mutable pages, then the compacted series, see {@code searchInNonCompactedIndex}), which is the order the deletion markers are
   * resolved in.
   */
  @FunctionalInterface
  protected interface KeyLookupSink {
    /**
     * @return false to stop the walk
     */
    boolean onPage(BasePage page, Binary pageBuffer, int count);
  }

  /**
   * The sink of the compacted part of {@link LSMTreeIndexMutable#holdsNoEntryFor}: it only asks whether some entry of a page, live or a deletion marker,
   * has the key, and builds no result for it. The walk stops at the first page that has one.
   */
  protected final class KeyPresenceSink implements KeyLookupSink {
    private final Object[] convertedKeys;
    private       boolean  present;

    protected KeyPresenceSink(final Object[] convertedKeys) {
      this.convertedKeys = convertedKeys;
    }

    @Override
    public boolean onPage(final BasePage page, final Binary pageBuffer, final int count) {
      if (!pageHoldsKey(page.getPageId().getPageNumber(), count, pageBuffer, convertedKeys))
        return true;
      present = true;
      return false;
    }

    protected boolean isPresent() {
      return present;
    }
  }

  /**
   * Whether an entry of the page has {@code convertedKeys} as its whole key. The same search as {@link #lookupInPage} with purpose 0
   * (the bounds of the page first, then a binary search) and the same comparison, without a {@link LookupResult} per page.
   */
  protected boolean pageHoldsKey(final int pageNum, final int count, final Binary pageBuffer, final Object[] convertedKeys) {
    if (count < 1)
      return false;

    final int startIndexArray = getHeaderSize(pageNum);

    int result = compareKey(pageBuffer, startIndexArray, convertedKeys, 0, count);
    if (result < 0)
      // LOWER THAN THE FIRST ENTRY
      return false;
    if (result == 0)
      return true;

    result = compareKey(pageBuffer, startIndexArray, convertedKeys, count - 1, count);
    if (result > 0)
      // HIGHER THAN THE LAST ENTRY
      return false;
    if (result == 0)
      return true;

    int low = 1;
    int high = count - 2;
    while (low <= high) {
      final int mid = (low + high) >>> 1;
      result = compareKey(pageBuffer, startIndexArray, convertedKeys, mid, count);
      if (result > 0)
        low = mid + 1;
      else if (result < 0)
        high = mid - 1;
      else
        return true;
    }
    return false;
  }
  /**
   * The sink of {@link LSMTreeIndex#getPostings}: every value of the key, decoded into primitives in the order the walk meets them,
   * deletion markers included, for {@link LSMTreeIndexPostings#resolve()} to apply them (issue #12458). It stops at a key-wide
   * deletion marker, which removes every older value of the key.
   */
  protected KeyLookupSink postingsSink(final Object[] convertedKeys, final LSMTreeIndexPostings postings) {
    return (page, pageBuffer, count) -> {
      final LookupResult result = lookupInPage(page.getPageId().getPageNumber(), count, pageBuffer, convertedKeys, 1);
      if (!result.found)
        return true;
      // The values of a page are read oldest first, which is how LSMTreeIndexPostings expects a page's values
      postings.startPage();
      for (int i = 0; i < result.valueBeginPositions.length; ++i) {
        pageBuffer.position(result.valueBeginPositions[i]);
        // through the serializer as readEntryValues reads it: with data encryption on, the count is encrypted, the RIDs are not
        final int items = (int) serializer.deserializeValue(database, pageBuffer, BinaryTypes.TYPE_INT, null);
        for (int v = 0; v < items; ++v) {
          // the layout of readEntryValue: a compressed RID, then the posting's statistics when the index stores them
          final int bucketId = (int) pageBuffer.getNumber();
          final long position = pageBuffer.getNumber();
          final int tf = storeTermFrequency ? (int) pageBuffer.getUnsignedNumber() : 0;
          final int docLength = storeTermFrequency ? (int) pageBuffer.getUnsignedNumber() : 0;
          postings.addRaw(bucketId, position, tf, docLength);
        }
      }
      return postings.endPage();
    };
  }

  /**
   * The sink of a {@code get()}: the live entries of the key, as {@link IndexCursorEntry} objects. Its three collections are created
   * when a page holds the key (issue #13243): the lookup of a type with many buckets probes the index of every bucket and
   * all but one of them miss, so a collection built per probe was most of what a lookup allocated.
   */
  final class EntryCollector implements KeyLookupSink {
    private final Object[]                                   originalKeys;
    private final Object[]                                   convertedKeys;
    private final int                                        limit;
    private       Set<IndexCursorEntry>                      entries;
    private       Set<TransactionIndexContext.ComparableKey> removedKeys;
    private       RidHashSet                                 deletedRIDs;

    private EntryCollector(final Object[] originalKeys, final Object[] convertedKeys, final int limit) {
      this.originalKeys = originalKeys;
      this.convertedKeys = convertedKeys;
      this.limit = limit;
    }

    @Override
    public boolean onPage(final BasePage page, final Binary pageBuffer, final int count) {
      return lookupInPageAndAddInResultset(page, pageBuffer, count, this);
    }

    /** The live entries found, an empty set when no page held the key. */
    public Set<IndexCursorEntry> entries() {
      return entries != null ? entries : Collections.emptySet();
    }
  }

  EntryCollector resultSetSink(final Object[] originalKeys, final Object[] convertedKeys, final int limit) {
    return new EntryCollector(originalKeys, convertedKeys, limit);
  }

  boolean lookupInPageAndAddInResultset(final BasePage currentPage, final Binary currentPageBuffer, final int count,
      final EntryCollector collector) {
    final LookupResult result = lookupInPage(currentPage.getPageId().getPageNumber(), count, currentPageBuffer,
        collector.convertedKeys, 1);
    if (result.found) {
      // REAL ALL THE ENTRIES
      final List<RID> allValues = readAllValuesFromResult(currentPageBuffer, result);

      // #4945: deletedRIDs is threaded from the caller across pages and the compacted sub-index, exactly like
      // removedKeys. For a non-unique index a per-RID tombstone and its ADD frequently live in different pages,
      // so a page-local deletedRIDs set resurrected the deleted RID once the walk reached the older page.
      final TransactionIndexContext.ComparableKey keys = new TransactionIndexContext.ComparableKey(collector.convertedKeys);

      // START FROM THE LAST ENTRY
      for (int i = allValues.size() - 1; i > -1; --i) {
        final RID rid = allValues.get(i);

        if (rid.getBucketId() < 0) {
          // Two different deletion markers share the negative-bucketId encoding - see LSMTreeIndexCursor#next() and
          // LSMTreeIndexCompactor#compactFull(), which resolve the same on-disk history and must stay in agreement
          // with this method (issue #7765):
          //   - REMOVED_ENTRY_RID = (-1, -1): a KEY-WIDE tombstone (remove(keys) with no RID), which kills every
          //     RID at this key written before it, on EVERY index - not only a unique one. Decoding it through
          //     getOriginalRID() would answer (-1, -1) again, matching no real record, and a per-RID
          //     deletedRIDs-only check would then be a no-op for it.
          //   - anything else: a PER-RID tombstone, which only removes that one RID.
          if (rid.getBucketId() == -1 && rid.getPosition() == -1) {
            if (collector.removedKeys == null)
              collector.removedKeys = new HashSet<>();
            collector.removedKeys.add(keys);
          } else {
            if (collector.deletedRIDs == null)
              collector.deletedRIDs = new RidHashSet();
            collector.deletedRIDs.add(getOriginalRID(rid));
          }
          continue;
        }

        // The walk is newest-to-oldest, so a key-wide tombstone already seen suppresses only the older entries
        // still to come - a newer INSERT at the same key, visited earlier in this loop, is unaffected.
        if (collector.removedKeys != null && collector.removedKeys.contains(keys)) {
          // Skipping rid because key is in removedKeys
          continue;
        }

        // For all indexes, check if this specific RID has been deleted
        if (collector.deletedRIDs != null && collector.deletedRIDs.contains(rid)) {
          // Skipping rid because it is in deletedRIDs
          continue;
        }

        if (collector.entries == null)
          collector.entries = new HashSet<>();
        collector.entries.add(new IndexCursorEntry(collector.originalKeys, rid, 1));

        if (collector.limit > -1 && collector.entries.size() >= collector.limit) {
          return false;
        }
      }
    }
    return true;
  }

  protected int getValuesFreePosition(final BasePage currentPage) {
    return currentPage.readInt(0);
  }

  protected void setValuesFreePosition(final MutablePage currentPage, final int newValuesFreePosition) {
    currentPage.writeInt(0, newValuesFreePosition);
  }

  protected RID getOriginalRID(final RID rid) {
    return new RID((rid.getBucketId() * -1) - 2, rid.getPosition());
  }

  private int findEntryOfSameKey(final Binary currentPageBuffer, final Object[] keys, final int startIndexArray, int mid, int start,
      int end, int step) {
    int result;
    for (int i = start; i != end; i += step) {
      currentPageBuffer.position(currentPageBuffer.getInt(startIndexArray + (i * INT_SERIALIZED_SIZE)));

      result = 1;
      for (int keyIndex = 0; keyIndex < keys.length; ++keyIndex) {
        final boolean notNull = version < 1 || currentPageBuffer.getByte() == 1;
        if (!notNull) {
          // #4947 (pre-existing corruption): the stored component is NULL. Breaking here with the PREVIOUS
          // component's result (0 when the prefix matched) declared (k,null) the "same key" as (k,v), and
          // the purpose-1 caller then applied MID's key size to every pointer of the run - (k,null)'s key
          // is shorter, so its value position landed mid-bytes and the read underflowed. Same key only if
          // the search component is null too; otherwise nulls sort LOW, matching compareKey().
          result = keys[keyIndex] == null ? 0 : 1;
          if (result != 0)
            break;
          continue;
        }

        if (keys[keyIndex] == null) {
          // Search component null vs stored non-null: not the same key (nulls sort LOW). The old code fed
          // the null into compareBytes/compare below - an NPE for string keys.
          result = -1;
          break;
        }

        result = compareKeyComponent(keys[keyIndex], keyIndex, currentPageBuffer);
        if (result != 0)
          break;
      }

      if (result == 0) {
        mid = i;
        statsAdjacentSteps.incrementAndGet();
      } else
        break;
    }
    return mid;
  }

  protected int findFirstEntryOfSameKey(final Binary currentPageBuffer, final Object[] keys, final int startIndexArray, int mid) {
    return findEntryOfSameKey(currentPageBuffer, keys, startIndexArray, mid, mid - 1, -1, -1);
  }

  protected int findLastEntryOfSameKey(final int count, final Binary currentPageBuffer, final Object[] keys,
      final int startIndexArray, int mid) {
    return findEntryOfSameKey(currentPageBuffer, keys, startIndexArray, mid, mid + 1, count, 1);
  }

  /**
   * Serializes a key into {@code scratch} for hashing (#5517), so a hash of those bytes means the same thing on the
   * compaction path and on the lookup path. Returns null - "not hashable" - for anything but a complete key, because a
   * partial key is a range and no hash can answer for a range.
   * <p>
   * It is NOT simply {@link #writeKeys}: a hash needs bytes that are equal whenever the INDEX considers the keys equal,
   * and for one type - DECIMAL - the serialized form is stricter than the comparator. That reconciliation lives in
   * {@link BinaryComparator#canonicalizeForByteEquality(Object[])}, shared with the HASH index, which has the same
   * hazard over its whole key path rather than only in a bloom filter (issue #7767).
   * <p>
   * Applied to the HASH only here: the bytes written into a page are untouched.
   */
  Binary serializeKeyForHashing(final Binary scratch, final Object[] convertedKeys) {
    if (convertedKeys == null || convertedKeys.length != binaryKeyTypes.length)
      return null;

    scratch.clear();
    writeKeys(scratch, BinaryComparator.canonicalizeForByteEquality(convertedKeys));
    return scratch;
  }

  /** The bytes a series compacted before negative zero was canonicalised hashed for the same key (issue #8920), as written. */
  Binary serializeKeyAsWrittenForHashing(final Binary scratch, final Object[] keys) {
    if (keys == null || keys.length != binaryKeyTypes.length)
      return null;

    scratch.clear();
    writeKeys(scratch, keys);
    return scratch;
  }

  private void writeKeys(final Binary buffer, final Object[] keys) {
    // WRITE KEYS
    for (int i = 0; i < binaryKeyTypes.length; ++i) {
      final Object value = keys[i];

      if (value == null)
        // WRITE 0 IF NULL
        buffer.putByte((byte) 0);
      else {
        // WRITE 1 + THE ACTUAL VALUE
        buffer.putByte((byte) 1);
        // Index keys must be deterministic (issue #5142/#4137): encryption uses a fresh random IV per call, so encrypting
        // keys would yield different ciphertext each time and break the ordered key comparison. Keys are always serialized
        // in clear; the record content they point to remains encrypted.
        serializer.serializeValue(database, buffer, storageKeyTypes[i], value, false);
      }
    }
  }
}
