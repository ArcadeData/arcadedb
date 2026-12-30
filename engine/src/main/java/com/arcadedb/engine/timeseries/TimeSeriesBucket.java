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
package com.arcadedb.engine.timeseries;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.ComponentFactory;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageApplyListener;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FailPoints;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Mutable TimeSeries bucket backed by paginated storage.
 * Stores samples in row-oriented format within pages for ACID compliance.
 * <p>
 * Header page (page 0) layout (offsets from PAGE_HEADER_SIZE) — 44 bytes:
 * - [0..3]   magic "TSBC" (4 bytes)
 * - [4]      formatVersion (1 byte)
 * - [5..6]   column count (short)
 * - [7..14]  total sample count (long)
 * - [15..22] min timestamp (long)
 * - [23..30] max timestamp (long)
 * - [31]     compaction in progress flag (byte)
 * - [32..39] compaction watermark (long) — sealed store offset
 * - [40..43] active data page count (int)
 * <p>
 * Data pages layout (offsets from PAGE_HEADER_SIZE):
 * - [0..1]   sample count in page (short, read as unsigned with &amp; 0xFFFF)
 * - [2..9]   min timestamp in page (long)
 * - [10..17] max timestamp in page (long)
 * - [18..]   row data: fixed-size rows [timestamp(8)|nullBitmap|col1|col2|...]
 *            nullBitmap: format version 2 only, ceil(n/8) bytes for the n nullable columns (none when n = 0)
 *            TAG STRING columns: a 4-byte {@link TimeSeriesTagDictionary} id (format version 1)
 *            other STRING columns: 2-byte length prefix + up to MAX_STRING_BYTES payload
 * <p>
 * <b>Format versions.</b> Version 0 stored every STRING column inline and reserved
 * {@code 2 + MAX_STRING_BYTES} for it in the stride, so a ten-tag row cost 2612 bytes of stride to
 * carry ~110 bytes of payload: 25 rows per 64 KB page and 24x page and WAL amplification (issue
 * #5519). Version 1 dictionary-encodes TAG STRING columns into a fixed 4-byte id, taking the same
 * schema to a 72-byte stride and ~900 rows per page. Both layouts are readable; which one a bucket
 * uses is decided by whether a dictionary was handed to it, which the schema's
 * {@code mutableFormatVersion} determines, so a database written by an older build keeps working.
 * <p>
 * Version 2 (issue #9721) puts a null bitmap after the timestamp: one bit per fixed-width column that has no value of its own
 * to spend on absence - the integral, boolean and datetime ones - set when the sample carries no value for it. A version-1 row
 * stores such a null as a real zero, which every aggregate then counted as a measurement. The bitmap is present only when the
 * type has such a column, so an all-floating-point or all-text schema keeps the version-1 stride. A type keeps the version it
 * was created with: the stride of its existing pages is that version's.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TimeSeriesBucket extends PaginatedComponent implements PageApplyListener {

  public static final  String BUCKET_EXT       = "tstb";
  public static final  int    MAX_STRING_BYTES = 256;

  /**
   * Mutable row format that stores TAG STRING columns inline, reserving the maximum width per row.
   */
  public static final int VERSION_INLINE_TAGS = 0;

  /**
   * Mutable row format that stores TAG STRING columns as a 4-byte tag-dictionary id (issue #5519).
   */
  public static final int VERSION_DICTIONARY_TAGS = 1;

  /**
   * Mutable row format that carries a null bitmap for the integral, boolean and datetime columns (issue #9721).
   */
  public static final int VERSION_NULL_BITMAP = 2;

  public static final  int CURRENT_VERSION = VERSION_NULL_BITMAP;
  /**
   * Width of a dictionary-encoded TAG column in the row stride.
   */
  private static final int DICT_ID_SIZE    = 4;
  private static final int MAGIC_VALUE     = 0x54534243; // "TSBC"

  // Header page offsets (from PAGE_HEADER_SIZE)
  private static final int HEADER_MAGIC_OFFSET            = 0;
  private static final int HEADER_FORMAT_VERSION_OFFSET   = 4;
  private static final int HEADER_COLUMN_COUNT_OFFSET     = 5;
  private static final int HEADER_SAMPLE_COUNT_OFFSET     = 7;
  private static final int HEADER_MIN_TS_OFFSET           = 15;
  private static final int HEADER_MAX_TS_OFFSET           = 23;
  private static final int HEADER_COMPACTION_FLAG         = 31;
  private static final int HEADER_COMPACTION_WATERMARK    = 32;
  private static final int HEADER_DATA_PAGE_COUNT         = 40;
  private static final int HEADER_SIZE                    = 44;

  // Data page offsets (from PAGE_HEADER_SIZE)
  // Sample count stored as short (2 bytes), read with & 0xFFFF to treat as unsigned (0..65535).
  // A page can never hold more than (pageSize - overhead) / rowSize samples, which is well under 65535.
  private static final int DATA_SAMPLE_COUNT_OFFSET = 0;
  private static final int DATA_MIN_TS_OFFSET       = 2;
  private static final int DATA_MAX_TS_OFFSET       = 10;
  private static final int DATA_ROWS_OFFSET         = 18;

  private List<ColumnDefinition> columns;
  private int                    rowSize; // fixed row size in bytes
  // Value-column kinds, resolved with rowSize so the boxed append path does not rebuild them per call.
  private byte[]                 columnKinds;
  // Per-type tag dictionary, or null for a format-version-0 bucket that stores tags inline. Not final:
  // a cold open builds a column-less stub through the component factory, and the shard supplies both
  // the columns and the dictionary once the type is known.
  private TimeSeriesTagDictionary tagDictionary;
  // The sealed store of the shard this bucket is the mutable layer of, set by the shard, or null while no shard is open on it: a
  // rename of this component moves the sealed file named after it, which is not a component (issue #10749)
  private volatile TimeSeriesSealedStore sealedStore;
  // The type's mutable row format version: whether a row carries a null bitmap (VERSION_NULL_BITMAP) is decided by it.
  private int                     formatVersion = CURRENT_VERSION;
  // Where the first value column starts inside a row: past the timestamp and the null bitmap, if any.
  private int                     valuesOffset  = 8;
  // Width of the null bitmap of a row, 0 when the row has none.
  private int                     nullBitmapBytes;
  // Indexed by the ordinal among non-timestamp columns: the column's bit in the null bitmap, or -1 when it has none.
  private int[]                   nullBits;
  // Per-row scratch for the null bitmap the append loop writes; a component is appended to by one transaction at a time.
  private byte[]                  nullBitmapScratch;
  // The most samples one compaction read decoded at once (see getLargestCompactionRead). Written by the compaction of the shard,
  // which compactionMutex serializes.
  private volatile int            largestCompactionRead;
  // Indexed by the ordinal among non-timestamp columns: whether that column is a 4-byte dictionary id.
  private boolean[]                     dictEncoded;
  // The ordinals of the dictionary-encoded columns, so the ingest path can walk only those.
  private int[]                         dictColumns;
  // Byte offset of each dictionary-encoded column inside a row, parallel to dictColumns, or -1 when a
  // variable-width column precedes it and the offset has to be walked per row.
  private int[]                         dictColumnRowOffsets;
  // Per data page, the distinct dictionary ids the page holds, indexed by page number (issue #8574).
  // Replaced wholesale on growth and on a layout change; a lost race only costs a rebuild.
  private volatile PageTagSummary[]     pageTagSummaries = new PageTagSummary[0];
  // Bumped when a replay rewrites a page at the version it already had. A summary is trusted only under the
  // generation a scan read before fetching any page, so one built from the pre-replay image is never reused after.
  private final AtomicLong              summaryGeneration = new AtomicLong();

  /**
   * The distinct dictionary ids one data page holds for each dictionary-encoded TAG column, so a scan with a tag
   * condition can drop a page that cannot hold the tag without reading a single row of it (issue #8574).
   * <p>
   * It is only ever trusted for the exact page image it was built from: the page version changes on every commit
   * that writes the page (an append, a compaction clearing it, a follower applying the leader's copy), and the
   * sample count is checked too. A page the current transaction has modified is never summarised or checked,
   * because its version does not move until commit.
   */
  private static final class PageTagSummary {
    private final long    version;
    private final int     sampleCount;
    private final long    generation;
    // Indexed like dictColumns; each array sorted ascending, without duplicates.
    private final int[][] ids;

    private PageTagSummary(final long version, final int sampleCount, final long generation, final int[][] ids) {
      this.version = version;
      this.sampleCount = sampleCount;
      this.generation = generation;
      this.ids = ids;
    }
  }

  /**
   * Factory handler for loading existing .tstb files during schema load.
   * Columns are set later via {@link #setColumns(List, TimeSeriesTagDictionary)} when the TimeSeries type is
   * initialized.
   * <p>
   * The page size, version and mode {@code ComponentFactory} recovered from the file name are passed straight
   * through, exactly as {@code LocalBucket}'s handler does (issue #6314). Re-deriving the page size from the live
   * {@code bucketDefaultPageSize} instead would address every page of an already-written file at a stride that is
   * not the one it was written with, which is a misaligned read of real bytes and not an exception.
   */
  public static class PaginatedComponentFactoryHandler implements ComponentFactory.PaginatedComponentFactoryHandler {
    @Override
    public PaginatedComponent createOnLoad(final DatabaseInternal database, final String name, final String filePath,
        final int id, final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
      return new TimeSeriesBucket(database, name, filePath, id, mode, pageSize, version, new ArrayList<>(), null);
    }
  }

  /**
   * Creates a new TimeSeries bucket storing tags inline (format version 0).
   */
  public TimeSeriesBucket(final DatabaseInternal database, final String name, final String filePath,
      final List<ColumnDefinition> columns) throws IOException {
    this(database, name, filePath, columns, null);
  }

  /**
   * Creates a new TimeSeries bucket.
   *
   * @param tagDictionary per-type tag dictionary, or {@code null} to store TAG STRING columns inline
   *                      as format version 0 did
   */
  public TimeSeriesBucket(final DatabaseInternal database, final String name, final String filePath,
      final List<ColumnDefinition> columns, final TimeSeriesTagDictionary tagDictionary) throws IOException {
    this(database, name, filePath, columns, tagDictionary, CURRENT_VERSION);
  }

  /**
   * Creates a new TimeSeries bucket in the given mutable row format.
   *
   * @param formatVersion the type's mutable row format version, which decides whether a row carries a null bitmap (issue #9721)
   */
  public TimeSeriesBucket(final DatabaseInternal database, final String name, final String filePath,
      final List<ColumnDefinition> columns, final TimeSeriesTagDictionary tagDictionary, final int formatVersion) throws IOException {
    super(database, name, filePath, BUCKET_EXT, ComponentFile.MODE.READ_WRITE,
        database.getConfiguration().getValueAsInteger(GlobalConfiguration.BUCKET_DEFAULT_PAGE_SIZE), CURRENT_VERSION);
    this.tagDictionary = tagDictionary;
    this.formatVersion = formatVersion;
    resolveLayout(columns);
    // Note: initHeaderPage() is NOT called here.
    // TimeSeriesShard calls it in a self-contained nested transaction after registering the
    // bucket with the schema, so the nested TX commit can resolve the file by its ID.
  }

  /**
   * Opens an existing TimeSeries bucket on the id, page size and version its own file name carries.
   * <p>
   * The {@code version} is what the file says, not {@link #CURRENT_VERSION}: which row layout this bucket reads is
   * decided by whether a dictionary was handed to it, so claiming the current version for a file written by a
   * build that stored tags inline would make {@link #getVersion()} disagree with both the file name and the
   * layout in use.
   */
  public TimeSeriesBucket(final DatabaseInternal database, final String name, final String filePath, final int id,
      final ComponentFile.MODE mode, final int pageSize, final int version, final List<ColumnDefinition> columns,
      final TimeSeriesTagDictionary tagDictionary) throws IOException {
    super(database, name, filePath, id, mode, pageSize, version);
    this.tagDictionary = tagDictionary;
    resolveLayout(columns);
  }

  /**
   * Sets column definitions and the tag dictionary together, which is what a cold open needs: the
   * factory handler builds a stub with neither, and both have to be in place before the row layout is
   * resolved or the stride would be computed for the wrong format version. Passing them separately is
   * deliberately not possible - the stride and the dictionary have to agree.
   */
  public void setColumns(final List<ColumnDefinition> columns, final TimeSeriesTagDictionary tagDictionary) {
    setColumns(columns, tagDictionary, CURRENT_VERSION);
  }

  /**
   * Same as above, in the type's own mutable row format version, which decides whether a row carries a null bitmap (issue
   * #9721). The stride depends on it, so it travels with the columns.
   */
  public void setColumns(final List<ColumnDefinition> columns, final TimeSeriesTagDictionary tagDictionary, final int formatVersion) {
    this.tagDictionary = tagDictionary;
    this.formatVersion = formatVersion;
    resolveLayout(columns);
  }

  /** Binds the sealed store of the shard built on this bucket, the one {@link #rename} moves with it (issue #10749). */
  void setSealedStore(final TimeSeriesSealedStore sealedStore) {
    this.sealedStore = sealedStore;
  }

  /**
   * Renames the component and the sealed file of its shard with it (issue #10749). A shard's sealed blocks are kept in a file named
   * after this component, {@code <component>.ts.sealed}, which is not a component and so has no rename of its own: moving the bucket
   * alone left the sealed blocks under the old name, where the shard opened under the new one never looked. Every route that moves
   * the component moves both, the rename of the type on the leader and the move by file id a follower applies from the rename
   * recorded in the schema entry. The sealed file is moved through the open store when there is one, so it goes on reading it; a
   * failure moves the component back.
   */
  @Override
  public void rename(final String newComponentName) throws IOException {
    final String oldComponentName = componentName;
    super.rename(newComponentName);
    try {
      final String directory = database.getDatabasePath() + File.separator;
      // LISTED BEFORE IT MOVES, AS THE COMPONENT WAS (ISSUE #15775). NOTHING TO LIST FOR A SHARD THAT NEVER SEALED A BLOCK
      final File sealedFile = new File(directory + oldComponentName + TimeSeriesSealedStore.FILE_EXTENSION);
      if (sealedFile.exists())
        database.getSchema().getEmbedded()
            .journalFileRename(sealedFile.toPath(), Path.of(directory + newComponentName + TimeSeriesSealedStore.FILE_EXTENSION));
      final TimeSeriesSealedStore store = sealedStore;
      if (store != null)
        store.rename(directory + newComponentName);
      else
        TimeSeriesSealedStore.renameFile(directory + oldComponentName, directory + newComponentName);
      FailPoints.hit(FailPoints.TYPE_RENAME_AFTER_FILE_MOVED);
    } catch (final IOException | RuntimeException e) {
      try {
        super.rename(oldComponentName);
      } catch (final IOException | RuntimeException rollback) {
        e.addSuppressed(rollback);
      }
      throw e;
    }
  }

  /**
   * Resolves everything the row format derives from the columns: the stride, the boxed-append kind
   * table, and which columns are dictionary-encoded. Doing it once here is what lets the read and
   * write loops decide a column's width with an array lookup instead of re-deriving it per value.
   */
  private void resolveLayout(final List<ColumnDefinition> columns) {
    this.columns = columns;
    this.columnKinds = ObjectColumnsRowSource.kindsOf(columns);

    int valueColumnCount = 0;
    for (final ColumnDefinition col : columns)
      if (col.getRole() != ColumnDefinition.ColumnRole.TIMESTAMP)
        valueColumnCount++;

    this.dictEncoded = new boolean[valueColumnCount];
    int dictCount = 0;
    int colIdx = 0;
    for (final ColumnDefinition col : columns) {
      if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (isDictionaryEncoded(col)) {
        dictEncoded[colIdx] = true;
        dictCount++;
      }
      colIdx++;
    }

    // The null bitmap (format version 2, issue #9721): one bit per fixed-width column with no value of its own to spend on
    // absence. A dictionary id is never one of them - a null tag is the empty string, which the dictionary already holds
    this.nullBits = new int[valueColumnCount];
    Arrays.fill(nullBits, -1);
    int nullable = 0;
    if (formatVersion >= VERSION_NULL_BITMAP) {
      colIdx = 0;
      for (final ColumnDefinition col : columns) {
        if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
          continue;
        if (!dictEncoded[colIdx] && col.getFixedSize() > 0 && TimeSeriesBatch.tracksNull(columnKinds[colIdx]))
          nullBits[colIdx] = nullable++;
        colIdx++;
      }
    }
    this.nullBitmapBytes = (nullable + 7) >>> 3;
    this.nullBitmapScratch = new byte[nullBitmapBytes];
    this.valuesOffset = 8 + nullBitmapBytes;

    this.dictColumns = new int[dictCount];
    this.dictColumnRowOffsets = new int[dictCount];
    int d = 0;
    int rowOffset = valuesOffset;
    colIdx = 0;
    for (final ColumnDefinition col : columns) {
      if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (dictEncoded[colIdx]) {
        dictColumns[d] = colIdx;
        dictColumnRowOffsets[d++] = rowOffset;
      }
      if (rowOffset >= 0) {
        final int fixed = dictEncoded[colIdx] ? DICT_ID_SIZE : col.getFixedSize();
        // An inline STRING is written packed, so whatever follows it moves from row to row.
        rowOffset = fixed > 0 ? rowOffset + fixed : -1;
      }
      colIdx++;
    }

    this.rowSize = calculateRowSize(columns);
    this.pageTagSummaries = new PageTagSummary[0];
  }

  /**
   * A column is dictionary-encoded when a dictionary exists and the column is a STRING TAG. FIELD
   * strings stay inline: a field is where high-cardinality text belongs, and interning it would grow
   * the dictionary without bound.
   */
  private boolean isDictionaryEncoded(final ColumnDefinition col) {
    return tagDictionary != null
        && col.getRole() == ColumnDefinition.ColumnRole.TAG
        && col.getDataType() == Type.STRING;
  }

  /**
   * Appends samples to the mutable bucket within the current transaction.
   *
   * @param timestamps array of timestamps (millisecond epoch)
   * @param columnValues array of column value arrays, one per non-timestamp column
   */
  public void appendSamples(final long[] timestamps, final Object[]... columnValues) throws IOException {
    appendSamples(newRowSource(timestamps, columnValues));
  }

  /**
   * Wraps boxed column arrays as a {@link TimeSeriesRowSource} over this bucket's columns. The arrays
   * are held, not copied, and the column kinds come from this bucket's cached table.
   */
  TimeSeriesRowSource newRowSource(final long[] timestamps, final Object[][] columnValues) {
    return new ObjectColumnsRowSource(columnKinds, columns, timestamps, columnValues);
  }

  /**
   * Appends samples to the mutable bucket within the current transaction, reading them straight off a
   * primitive row source so a caller holding primitive data never boxes a value (issue #5474).
   * <p>
   * Interns the batch's new tag values first, before a single data page is touched: interning commits
   * its own transaction, nested in the current one, which keeps the dictionary pages out of this
   * transaction's page set and, with it, out of any MVCC conflict with the rows about to be written.
   * The shard does not come through here: it interns before it begins its append transaction, so an
   * append costs one level of nesting whatever its tag values (issue #12807), and then calls
   * {@link #appendInternedSamples}.
   */
  public void appendSamples(final TimeSeriesRowSource source) throws IOException {
    internTagValues(source);
    appendInternedSamples(source);
  }

  /**
   * Appends samples whose tag values {@link #internTagValues} has interned, within the current transaction.
   * <p>
   * The page bookkeeping is hoisted out of the per-sample loop: the header page is resolved once and
   * its counters are folded in registers until the end of the batch, and the active data page is kept
   * across samples until it fills. Doing it per sample cost three {@code PageId} allocations and three
   * transaction map lookups for every point written - more garbage than the boxing the primitive row
   * source removes.
   */
  void appendInternedSamples(final TimeSeriesRowSource source) throws IOException {
    final int sampleCount = source.size();
    if (sampleCount == 0)
      return;

    final TransactionContext tx = database.getTransaction();
    final MutablePage headerPage = tx.getPageToModify(new PageId(database, fileId, 0), pageSize, false);

    long totalSamples = headerPage.readLong(HEADER_SAMPLE_COUNT_OFFSET);
    long minTs = headerPage.readLong(HEADER_MIN_TS_OFFSET);
    long maxTs = headerPage.readLong(HEADER_MAX_TS_OFFSET);

    final int maxSamplesPerPage = getMaxSamplesPerPage();
    final int columnCount = columns.size();

    MutablePage dataPage = null;
    int samplesInPage = 0;
    long pageMinTs = 0;
    long pageMaxTs = 0;

    for (int i = 0; i < sampleCount; i++) {
      if (dataPage == null || samplesInPage >= maxSamplesPerPage) {
        if (dataPage != null)
          flushDataPageHeader(dataPage, samplesInPage, pageMinTs, pageMaxTs);

        dataPage = getOrCreateActiveDataPage(tx, headerPage);
        samplesInPage = dataPage.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
        pageMinTs = samplesInPage == 0 ? Long.MAX_VALUE : dataPage.readLong(DATA_MIN_TS_OFFSET);
        pageMaxTs = samplesInPage == 0 ? Long.MIN_VALUE : dataPage.readLong(DATA_MAX_TS_OFFSET);
      }

      final long timestamp = source.getTimestamp(i);
      final int rowOffset = DATA_ROWS_OFFSET + samplesInPage * rowSize;
      dataPage.writeLong(rowOffset, timestamp);
      if (nullBitmapBytes > 0)
        Arrays.fill(nullBitmapScratch, (byte) 0);

      int colOffset = rowOffset + valuesOffset;
      int colIdx = 0;
      for (int c = 0; c < columnCount; c++) {
        final ColumnDefinition col = columns.get(c);
        if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
          continue;

        // The width table decides, not the type name: a column with no fixed width is stored
        // length-prefixed, which is the only encoding the reader can walk past (issue #5475).
        final int fixedSize = col.getFixedSize();
        if (dictEncoded[colIdx]) {
          // Every value was interned before this method ran, and an id is never taken back, so this lookup always resolves.
          dataPage.writeInt(colOffset, tagDictionary.getId(source.getStringValue(i, colIdx)));
          colOffset += DICT_ID_SIZE;
        } else if (fixedSize > 0) {
          final int nullBit = nullBits[colIdx];
          if (nullBit >= 0 && source.isNull(i, colIdx)) {
            // No value: the bit says so, and the slot holds a zero no reader takes for a measurement (issue #9721)
            nullBitmapScratch[nullBit >>> 3] |= (byte) (1 << (nullBit & 7));
            colOffset += writeRawValue(dataPage, colOffset, fixedSize, 0L);
          } else
            colOffset += writeRawValue(dataPage, colOffset, fixedSize, source.getRawValue(i, colIdx));
        } else
          colOffset += writeStringValue(dataPage, colOffset, col, source.getStringValue(i, colIdx));
        colIdx++;
      }
      // Written on every row, not only on a row with a null: a data page is reused after compaction and holds old bytes
      if (nullBitmapBytes > 0)
        dataPage.writeByteArray(rowOffset + 8, nullBitmapScratch);

      samplesInPage++;
      if (timestamp < pageMinTs)
        pageMinTs = timestamp;
      if (timestamp > pageMaxTs)
        pageMaxTs = timestamp;

      totalSamples++;
      if (timestamp < minTs)
        minTs = timestamp;
      if (timestamp > maxTs)
        maxTs = timestamp;
    }

    flushDataPageHeader(dataPage, samplesInPage, pageMinTs, pageMaxTs);

    writeHeaderCounters(headerPage, totalSamples, minTs, maxTs);
  }

  /**
   * Assigns a dictionary id to every tag value in the batch that does not already have one, committing the
   * new ones in the dictionary's own transaction (see {@link TimeSeriesTagDictionary#internAll}).
   * <p>
   * Steady state costs one lookup per distinct run of values and no transaction at all: a tag repeats
   * heavily within a batch, so the per-column {@code lastSeen} reference check absorbs runs before the
   * map is consulted, and after warm-up nothing is ever missing.
   */
  void internTagValues(final TimeSeriesRowSource source) throws IOException {
    if (dictColumns.length == 0)
      return;

    final int sampleCount = source.size();
    List<String> missing = null;
    for (final int colIdx : dictColumns) {
      String lastSeen = null;
      for (int i = 0; i < sampleCount; i++) {
        final String value = source.getStringValue(i, colIdx);
        if (value == null || value.isEmpty() || value == lastSeen)
          continue;
        lastSeen = value;
        if (tagDictionary.getId(value) == TimeSeriesTagDictionary.NO_ID) {
          if (missing == null)
            missing = new ArrayList<>();
          missing.add(value);
        }
      }
    }

    if (missing != null)
      tagDictionary.internAll(missing);
  }

  private static void flushDataPageHeader(final MutablePage page, final int samplesInPage, final long minTs, final long maxTs) {
    page.writeShort(DATA_SAMPLE_COUNT_OFFSET, (short) samplesInPage);
    page.writeLong(DATA_MIN_TS_OFFSET, minTs);
    page.writeLong(DATA_MAX_TS_OFFSET, maxTs);
  }

  /**
   * Scans the mutable bucket for samples in the given time range.
   *
   * @param fromTs start timestamp (inclusive)
   * @param toTs   end timestamp (inclusive)
   * @param columnIndices which columns to return (null = all)
   *
   * @return list of sample rows: each row is Object[] { timestamp, col1, col2, ... }
   */
  public List<Object[]> scanRange(final long fromTs, final long toTs, final int[] columnIndices) throws IOException {
    return scanRange(fromTs, toTs, columnIndices, null);
  }

  /**
   * {@link #scanRange(long, long, int[])}, counting the pages it discarded on their header, the pages it
   * examined and the rows it materialised into {@code metrics} (issue #7717). {@code null} means "do not
   * count".
   * <p>
   * The counters matter here for the same reason they do on the sealed side: without them a read answered
   * entirely from the mutable bucket - which is every read of a type whose compaction interval has not
   * elapsed - reported nothing at all, so a dashboard showed zero work for a query that had done plenty.
   * {@link #scanRangeDescending} has counted this way all along; this is the ascending twin catching up.
   */
  public List<Object[]> scanRange(final long fromTs, final long toTs, final int[] columnIndices,
      final AggregationMetrics metrics) throws IOException {
    return scanRange(fromTs, toTs, columnIndices, null, metrics);
  }

  /**
   * {@link #scanRange(long, long, int[], AggregationMetrics)} with the tag filter applied HERE, straight off the
   * page, instead of by the caller against the row this hands back (issue #7733).
   * <p>
   * The two are not the same test whenever {@code columnIndices} is a projection: a row built from a subset of the
   * columns cannot answer a condition on a column outside it, so a caller filtering the returned row had to drop
   * every row - the query answered nothing at all - while the sealed layer's fast path answered the matching rows
   * for the very same query. Evaluated against the page there is no such thing as a column the filter cannot see:
   * {@link #matchesTagFilter} walks the row's stored columns by their schema position, which the projection does
   * not change. Filtering here is also what the descending and ascending scans have always done, so this puts the
   * unlimited scan on the same footing, and it is cheaper besides - a rejected row is never materialised.
   *
   * @param tagFilter optional tag filter, evaluated on the page; a condition on a column outside
   *                  {@code columnIndices} is applied like any other
   */
  public List<Object[]> scanRange(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final AggregationMetrics metrics) throws IOException {
    return scanRange(fromTs, toTs, columnIndices, tagFilter, metrics, null);
  }

  /**
   * Same as above, with every row it holds added to {@code account} as it is read.
   *
   * @param account may be {@code null}, which charges nothing and never ends the scan
   */
  List<Object[]> scanRange(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account) throws IOException {
    final List<Object[]> results = new ArrayList<>();
    final int dataPageCount = getDataPageCount();

    final TagMatcher[] matchers = tagFilter == null ? null : buildTagMatchers(tagFilter);
    // Read before any page is fetched: see summaryGeneration
    final long generation = summaryGeneration.get();
    if (tagFilter != null && matchers == null)
      // A condition no value in the dictionary can satisfy: nothing can match.
      return results;

    for (int pageNum = 1; pageNum <= dataPageCount; pageNum++) {
      if (account != null)
        account.check();
      final BasePage page = database.getTransaction().getPage(new PageId(database, fileId, pageNum), pageSize);

      final int sampleCount = page.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      if (sampleCount == 0)
        continue;

      final long pageMinTs = page.readLong(DATA_MIN_TS_OFFSET);
      final long pageMaxTs = page.readLong(DATA_MAX_TS_OFFSET);

      // Skip pages outside range
      if (pageMaxTs < fromTs || pageMinTs > toTs) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      if (matchers != null && !pageMayHoldTags(page, pageNum, sampleCount, matchers, generation)) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      if (metrics != null)
        metrics.addScannedPage();

      int materialized = 0;
      for (int row = 0; row < sampleCount; row++) {
        final int rowOffset = DATA_ROWS_OFFSET + row * rowSize;
        final long ts = page.readLong(rowOffset);

        if (ts < fromTs || ts > toTs)
          continue;
        if (matchers != null && !matchesTagFilter(page, rowOffset, matchers))
          continue;

        final Object[] sample = readRow(page, rowOffset, columnIndices);
        if (account != null)
          account.add(sample);
        results.add(sample);
        materialized++;
      }

      if (metrics != null && materialized > 0)
        metrics.addMaterializedRows(materialized);
    }
    return results;
  }

  /**
   * Scans the mutable bucket newest-first and returns at most {@code limit} rows, the newest ones in
   * the requested range.
   * <p>
   * Data pages are visited from the last to the first and are pruned on their min/max timestamp
   * header, so a top-N query never materialises the rows of a page that cannot contribute. Rows are
   * not assumed to be globally ordered across pages (late arrivals are always appended to the last
   * page), which is why a page whose maximum is older than the current cut-off is skipped rather
   * than ending the walk.
   *
   * @param fromTs        start timestamp (inclusive)
   * @param toTs          end timestamp (inclusive)
   * @param columnIndices which columns to return (null = all)
   * @param tagFilter     optional tag filter, evaluated straight off the page so non-matching rows
   *                      cost no allocation
   * @param limit         maximum number of rows to return, 0 or less means unlimited
   * @param metrics       optional page and row counters, may be {@code null}
   *
   * @return list of sample rows ordered from the newest to the oldest
   */
  public List<Object[]> scanRangeDescending(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final int limit, final AggregationMetrics metrics) throws IOException {
    return scanRangeDescending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /**
   * Same as above, with every row it holds added to {@code account} as it is read.
   *
   * @param account may be {@code null}, which charges nothing and never ends the scan
   */
  List<Object[]> scanRangeDescending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account) throws IOException {
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;
    final int dataPageCount = getDataPageCount();

    final TagMatcher[] matchers = tagFilter == null ? null : buildTagMatchers(tagFilter);
    // Read before any page is fetched: see summaryGeneration
    final long generation = summaryGeneration.get();
    if (tagFilter != null && matchers == null)
      // A condition no value in the dictionary can satisfy: nothing can match.
      return new ArrayList<>();

    // Bounded queries keep the current best rows in a min-heap on the timestamp, so the cut-off is
    // always exact and a row is materialised only when it really enters the result. Unlimited
    // queries have no cut-off to maintain and just collect.
    final PriorityQueue<Object[]> heap = need == Integer.MAX_VALUE ?
        null :
        new PriorityQueue<>(Math.min(need, 1024), (a, b) -> Long.compare((long) a[0], (long) b[0]));
    final List<Object[]> collected = heap == null ? new ArrayList<>() : null;

    // Timestamp of the oldest row retained so far: with `need` rows already held, nothing older can
    // enter the result.
    long cutoffTs = Long.MIN_VALUE;
    int held = 0;

    for (int pageNum = dataPageCount; pageNum >= 1; pageNum--) {
      if (account != null)
        account.check();
      final BasePage page = database.getTransaction().getPage(new PageId(database, fileId, pageNum), pageSize);

      final int sampleCount = page.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      if (sampleCount == 0)
        continue;

      final long pageMinTs = page.readLong(DATA_MIN_TS_OFFSET);
      final long pageMaxTs = page.readLong(DATA_MAX_TS_OFFSET);

      // Skip pages outside range
      if (pageMaxTs < fromTs || pageMinTs > toTs) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      // Skip pages that cannot beat the rows already collected
      if (held >= need && pageMaxTs <= cutoffTs) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      // Skip pages that hold no row of the tag, without reading their rows (issue #8574)
      if (matchers != null && !pageMayHoldTags(page, pageNum, sampleCount, matchers, generation)) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      if (metrics != null)
        metrics.addScannedPage();

      // Rows are appended in arrival order, so walking a page backwards yields the newest rows first
      // and the cut-off starts rejecting the rest of the page almost immediately.
      for (int row = sampleCount - 1; row >= 0; row--) {
        final int rowOffset = DATA_ROWS_OFFSET + row * rowSize;
        final long ts = page.readLong(rowOffset);

        if (ts < fromTs || ts > toTs)
          continue;
        if (held >= need && ts <= cutoffTs)
          continue;
        if (matchers != null && !matchesTagFilter(page, rowOffset, matchers))
          continue;

        final Object[] materialized = readRow(page, rowOffset, columnIndices);
        // Once the limit is reached a row takes the place of another one, and what is held stays the same
        if (account != null && held < need)
          account.add(materialized);
        if (metrics != null)
          metrics.addMaterializedRows(1);

        if (heap == null) {
          collected.add(materialized);
          held++;
          continue;
        }

        heap.add(materialized);
        if (heap.size() > need)
          heap.poll();
        held = heap.size();
        if (held >= need)
          cutoffTs = (long) heap.peek()[0];
      }
    }

    final List<Object[]> results = heap == null ? collected : new ArrayList<>(heap);
    TimeSeriesSealedStore.trimToDescendingLimit(results, need);
    return results;
  }

  /**
   * Scans the mutable bucket oldest-first and returns at most {@code limit} rows, the oldest ones in
   * the requested range (issue #7336).
   * <p>
   * The ascending mirror of {@link #scanRangeDescending}, with the same page pruning and the same
   * assumption - none - about rows being globally ordered across pages: late arrivals are always
   * appended to the last page, so a page whose minimum is newer than the current cut-off is skipped
   * rather than ending the walk.
   *
   * @param fromTs        start timestamp (inclusive)
   * @param toTs          end timestamp (inclusive)
   * @param columnIndices which columns to return (null = all)
   * @param tagFilter     optional tag filter, evaluated straight off the page so non-matching rows
   *                      cost no allocation
   * @param limit         maximum number of rows to return, 0 or less means unlimited
   * @param metrics       optional page and row counters, may be {@code null}
   *
   * @return list of sample rows ordered from the oldest to the newest
   */
  public List<Object[]> scanRangeAscending(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final int limit, final AggregationMetrics metrics) throws IOException {
    return scanRangeAscending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /**
   * Same as above, with every row it holds added to {@code account} as it is read.
   *
   * @param account may be {@code null}, which charges nothing and never ends the scan
   */
  List<Object[]> scanRangeAscending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account) throws IOException {
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;
    final int dataPageCount = getDataPageCount();

    final TagMatcher[] matchers = tagFilter == null ? null : buildTagMatchers(tagFilter);
    // Read before any page is fetched: see summaryGeneration
    final long generation = summaryGeneration.get();
    if (tagFilter != null && matchers == null)
      // A condition no value in the dictionary can satisfy: nothing can match.
      return new ArrayList<>();

    // Bounded queries keep the current best rows in a max-heap on the timestamp, so the cut-off is
    // always exact and a row is materialised only when it really enters the result. Unlimited
    // queries have no cut-off to maintain and just collect.
    final PriorityQueue<Object[]> heap = need == Integer.MAX_VALUE ?
        null :
        new PriorityQueue<>(Math.min(need, 1024), (a, b) -> Long.compare((long) b[0], (long) a[0]));
    final List<Object[]> collected = heap == null ? new ArrayList<>() : null;

    // Timestamp of the newest row retained so far: with `need` rows already held, nothing newer can
    // enter the result.
    long cutoffTs = Long.MAX_VALUE;
    int held = 0;

    for (int pageNum = 1; pageNum <= dataPageCount; pageNum++) {
      if (account != null)
        account.check();
      final BasePage page = database.getTransaction().getPage(new PageId(database, fileId, pageNum), pageSize);

      final int sampleCount = page.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      if (sampleCount == 0)
        continue;

      final long pageMinTs = page.readLong(DATA_MIN_TS_OFFSET);
      final long pageMaxTs = page.readLong(DATA_MAX_TS_OFFSET);

      // Skip pages outside range
      if (pageMaxTs < fromTs || pageMinTs > toTs) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      // Skip pages that cannot beat the rows already collected
      if (held >= need && pageMinTs >= cutoffTs) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      // Skip pages that hold no row of the tag, without reading their rows (issue #8574)
      if (matchers != null && !pageMayHoldTags(page, pageNum, sampleCount, matchers, generation)) {
        if (metrics != null)
          metrics.addSkippedPage();
        continue;
      }

      if (metrics != null)
        metrics.addScannedPage();

      for (int row = 0; row < sampleCount; row++) {
        final int rowOffset = DATA_ROWS_OFFSET + row * rowSize;
        final long ts = page.readLong(rowOffset);

        if (ts < fromTs || ts > toTs)
          continue;
        if (held >= need && ts >= cutoffTs)
          continue;
        if (matchers != null && !matchesTagFilter(page, rowOffset, matchers))
          continue;

        final Object[] materialized = readRow(page, rowOffset, columnIndices);
        // Once the limit is reached a row takes the place of another one, and what is held stays the same
        if (account != null && held < need)
          account.add(materialized);
        if (metrics != null)
          metrics.addMaterializedRows(1);

        if (heap == null) {
          collected.add(materialized);
          held++;
          continue;
        }

        heap.add(materialized);
        if (heap.size() > need)
          heap.poll();
        held = heap.size();
        if (held >= need)
          cutoffTs = (long) heap.peek()[0];
      }
    }

    final List<Object[]> results = heap == null ? collected : new ArrayList<>(heap);
    TimeSeriesSealedStore.trimToAscendingLimit(results, need);
    return results;
  }

  /**
   * A tag condition prepared for repeated evaluation against raw page bytes.
   * <p>
   * String tags are by far the common case and used to cost a {@code byte[]} plus a {@code String}
   * per row examined. Pre-encoding the candidate values lets the comparison run straight on the page.
   */
  private static final class TagMatcher {
    private final int      columnIndex;
    private final Set<?>   values;
    private final byte[][] utf8Values;
    // Non-null only for a dictionary-encoded column: the candidates resolved to ids once, so the
    // per-row test is an int compare against a tiny array.
    private final int[]    dictIds;
    // Position of the column in dictColumns, which is where a PageTagSummary keeps its ids; -1 when not encoded.
    private final int      dictSlot;

    private TagMatcher(final int columnIndex, final Set<?> values, final byte[][] utf8Values, final int[] dictIds,
        final int dictSlot) {
      this.columnIndex = columnIndex;
      this.values = values;
      this.utf8Values = utf8Values;
      this.dictIds = dictIds;
      this.dictSlot = dictSlot;
    }
  }

  /**
   * Prepares the filter for the scan, or returns {@code null} when it can never match.
   * <p>
   * The projection plays no part in this (issue #7733). The matchers are evaluated by
   * {@link #matchesTagFilter} against the PAGE, which carries every column whatever the caller asked to be
   * handed back, and the projection is applied afterwards by {@link #readRow}. A condition on a column outside
   * the projection is therefore an ordinary condition, not an unsatisfiable one: refusing it here made
   * {@code fields:[value], tags:{host:web1}} answer zero rows on the mutable layer and on sealed slow-path
   * blocks, while sealed fast-path blocks - which decide on the block's tag metadata and never consult the
   * projection - answered the matching ones. One query, three answers, chosen by how far compaction had got.
   * <p>
   * {@code null} still means "nothing can match", but now for the one reason that is true of the data rather
   * than of the request: a dictionary-encoded condition whose every candidate is a value the dictionary has
   * never seen.
   */
  private TagMatcher[] buildTagMatchers(final TagFilter tagFilter) {
    final List<TagFilter.Condition> conditions = tagFilter.getConditions();
    final TagMatcher[] matchers = new TagMatcher[conditions.size()];

    for (int i = 0; i < conditions.size(); i++) {
      final TagFilter.Condition cond = conditions.get(i);

      if (cond.columnIndex() >= 0 && cond.columnIndex() < dictEncoded.length && dictEncoded[cond.columnIndex()]) {
        // Resolve the candidates to ids once. A candidate the dictionary has never seen cannot appear
        // in any row, so it is dropped; if that leaves nothing, the condition is unsatisfiable and the
        // whole filter can be answered without touching a page.
        final int[] resolved = new int[cond.matchValues().size()];
        int found = 0;
        for (final Object value : cond.matchValues()) {
          final int id = tagDictionary.getId(value == null ? null : value.toString());
          if (id != TimeSeriesTagDictionary.NO_ID)
            resolved[found++] = id;
        }
        if (found == 0)
          return null;
        final int[] dictIds = Arrays.copyOf(resolved, found);
        Arrays.sort(dictIds);
        matchers[i] = new TagMatcher(cond.columnIndex(), cond.matchValues(), null, dictIds, dictSlotOf(cond.columnIndex()));
        continue;
      }

      boolean allStrings = !cond.matchValues().isEmpty();
      for (final Object value : cond.matchValues())
        if (!(value instanceof String)) {
          allStrings = false;
          break;
        }

      byte[][] utf8Values = null;
      if (allStrings) {
        utf8Values = new byte[cond.matchValues().size()][];
        int v = 0;
        for (final Object value : cond.matchValues())
          utf8Values[v++] = ((String) value).getBytes(StandardCharsets.UTF_8);
      }

      matchers[i] = new TagMatcher(cond.columnIndex(), cond.matchValues(), utf8Values, null, -1);
    }
    return matchers;
  }

  /**
   * Evaluates the prepared conditions directly against the page, without materialising the row.
   */
  private boolean matchesTagFilter(final BasePage page, final int rowOffset, final TagMatcher[] matchers) {
    for (final TagMatcher matcher : matchers) {
      int colOffset = rowOffset + valuesOffset;
      int colIdx = 0;
      ColumnDefinition target = null;
      for (int c = 0; c < columns.size(); c++) {
        final ColumnDefinition col = columns.get(c);
        if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
          continue;
        if (colIdx == matcher.columnIndex) {
          target = col;
          break;
        }
        colOffset += getColumnStorageSize(page, colOffset, col, colIdx);
        colIdx++;
      }

      if (target == null)
        return false;

      if (matcher.dictIds != null) {
        // Dictionary-encoded: an int compare, no decode and no allocation.
        if (!matchesDictId(page.readInt(colOffset), matcher.dictIds))
          return false;
      }
      // The byte comparison only applies to a STRING column: on any other type the leading bytes are
      // not a length prefix and the value has to be decoded.
      else if (matcher.utf8Values != null && target.getDataType() == Type.STRING) {
        if (!matchesUtf8(page, colOffset, matcher.utf8Values))
          return false;
      } else if (!matcher.values.contains(isNullAt(page, rowOffset, colIdx) ? null : readColumnValue(page, colOffset, target, colIdx)))
        return false;
    }
    return true;
  }

  private int dictSlotOf(final int columnIndex) {
    for (int d = 0; d < dictColumns.length; d++)
      if (dictColumns[d] == columnIndex)
        return d;
    return -1;
  }

  /**
   * Whether the page can hold a row satisfying every dictionary-encoded condition, answered from the page's
   * {@link PageTagSummary} instead of its rows (issue #8574). {@code true} whenever it cannot tell: no dictionary
   * condition, or a page this transaction has modified.
   * <p>
   * The conditions are a conjunction, so one condition none of whose candidates the page holds rules the page out.
   * Without this a scan for a tag had nothing to stop it on a page that did not hold the tag: the descending walk
   * prunes on a cut-off, and a shard or a stretch of pages with no row of the tag never produces one, so every row
   * of it was read and tag-checked to find nothing.
   */
  private boolean pageMayHoldTags(final BasePage page, final int pageNum, final int sampleCount, final TagMatcher[] matchers,
      final long generation) {
    boolean anyDict = false;
    for (final TagMatcher matcher : matchers)
      if (matcher.dictSlot >= 0) {
        anyDict = true;
        break;
      }
    if (!anyDict)
      return true;

    final PageTagSummary summary = pageTagSummary(page, pageNum, sampleCount, generation);
    if (summary == null)
      return true;

    for (final TagMatcher matcher : matchers) {
      if (matcher.dictSlot < 0)
        continue;
      final int[] present = summary.ids[matcher.dictSlot];
      boolean found = false;
      for (final int candidate : matcher.dictIds)
        if (Arrays.binarySearch(present, candidate) >= 0) {
          found = true;
          break;
        }
      if (!found)
        return false;
    }
    return true;
  }

  @Override
  public PageApplyListener getPageApplyListener() {
    return this;
  }

  /**
   * A replay can rewrite a page at its SAME version (a torn-write repair), so a tag summary cached for that version may describe bytes the
   * page no longer holds (issue #8574). A newer version needs nothing: the summary is keyed on the version it was built from.
   */
  @Override
  public void pageApplied(final MutablePage page, final boolean sameVersion) {
    if (sameVersion)
      invalidatePageTagSummary(page.getPageId().getPageNumber());
  }

  /**
   * Drops the cached tag summary of one data page. Called when the page is rewritten outside a transaction of this
   * process, by WAL recovery or HA replay: a torn-write repair rewrites a page at the version it already had, which
   * the version check in {@link #pageTagSummary} cannot see (issue #8574).
   */
  public void invalidatePageTagSummary(final int pageNum) {
    // First the generation, so a summary a concurrent scan builds from the pre-replay image and publishes after the
    // slot below is cleared carries a generation no later scan accepts.
    summaryGeneration.incrementAndGet();
    final PageTagSummary[] cache = pageTagSummaries;
    if (pageNum >= 0 && pageNum < cache.length)
      cache[pageNum] = null;
  }

  /**
   * Returns the tag summary of the page, building and caching it when the cached one is missing or describes
   * another image of the page. {@code null} for a page modified by the current transaction: its version only moves
   * at commit, so neither a cached summary nor one built from it could be told apart from the committed image.
   */
  private PageTagSummary pageTagSummary(final BasePage page, final int pageNum, final int sampleCount, final long generation) {
    if (page instanceof MutablePage)
      return null;

    final long version = page.getVersion();
    PageTagSummary[] cache = pageTagSummaries;
    if (pageNum < cache.length) {
      final PageTagSummary cached = cache[pageNum];
      if (cached != null && cached.version == version && cached.sampleCount == sampleCount && cached.generation == generation)
        return cached;
    }

    final PageTagSummary summary = new PageTagSummary(version, sampleCount, generation, collectDictIds(page, sampleCount));

    cache = pageTagSummaries;
    if (pageNum >= cache.length) {
      cache = Arrays.copyOf(cache, Math.max(pageNum + 1, cache.length * 2));
      cache[pageNum] = summary;
      pageTagSummaries = cache;
    } else
      // A plain element store, not a volatile publication: another thread may not see it and rebuild the summary
      // itself. That is the only cost - PageTagSummary is immutable (final fields) and checked against the page
      // version before use, so no thread can read a half-built or stale one.
      cache[pageNum] = summary;
    return summary;
  }

  private int[][] collectDictIds(final BasePage page, final int sampleCount) {
    final int[][] result = new int[dictColumns.length][];
    final int[] ids = new int[sampleCount];
    for (int d = 0; d < dictColumns.length; d++) {
      final int fixedOffset = dictColumnRowOffsets[d];
      for (int row = 0; row < sampleCount; row++) {
        final int rowOffset = DATA_ROWS_OFFSET + row * rowSize;
        ids[row] = page.readInt(fixedOffset >= 0 ? rowOffset + fixedOffset : columnOffset(page, rowOffset, dictColumns[d]));
      }
      Arrays.sort(ids, 0, sampleCount);
      int distinct = 0;
      for (int i = 0; i < sampleCount; i++)
        if (distinct == 0 || ids[i] != ids[distinct - 1])
          ids[distinct++] = ids[i];
      result[d] = Arrays.copyOf(ids, distinct);
    }
    return result;
  }

  /**
   * Walks the row's stored columns to the one at ordinal {@code columnIndex}, the way {@link #matchesTagFilter} does.
   */
  private int columnOffset(final BasePage page, final int rowOffset, final int columnIndex) {
    int colOffset = rowOffset + valuesOffset;
    int colIdx = 0;
    for (int c = 0; c < columns.size(); c++) {
      final ColumnDefinition col = columns.get(c);
      if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (colIdx == columnIndex)
        return colOffset;
      colOffset += getColumnStorageSize(page, colOffset, col, colIdx);
      colIdx++;
    }
    throw new IllegalStateException("Column " + columnIndex + " not found in TimeSeries bucket '" + getName() + "'");
  }

  private static boolean matchesDictId(final int id, final int[] candidates) {
    for (final int candidate : candidates)
      if (candidate == id)
        return true;
    return false;
  }

  /**
   * Compares the STRING stored at {@code offset} against the pre-encoded candidates, allocation-free.
   */
  private static boolean matchesUtf8(final BasePage page, final int offset, final byte[][] candidates) {
    final int len = page.readShort(offset) & 0xFFFF;
    for (final byte[] candidate : candidates) {
      if (candidate.length != len)
        continue;
      boolean equal = true;
      for (int i = 0; i < len; i++)
        if ((byte) page.readByte(offset + 2 + i) != candidate[i]) {
          equal = false;
          break;
        }
      if (equal)
        return true;
    }
    return false;
  }

  /**
   * Returns a lazy iterator over samples in the given time range.
   * Only one page is loaded at a time, keeping memory usage O(pageSize).
   *
   * @param fromTs        start timestamp (inclusive)
   * @param toTs          end timestamp (inclusive)
   * @param columnIndices which columns to return (null = all)
   *
   * @return iterator yielding Object[] { timestamp, col1, col2, ... }
   */
  public Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices) throws IOException {
    return iterateRange(fromTs, toTs, columnIndices, null);
  }

  /**
   * {@link #iterateRange(long, long, int[])}, counting the pages it discards on their header, the pages it
   * examines and the rows it materialises into {@code metrics} (issue #7717). {@code null} means "do not
   * count".
   * <p>
   * This is the mutable half of {@code TimeSeriesEngine.aggregateMulti}, so without it an aggregation answered
   * mostly from uncompacted data reported zero pages and zero rows while genuinely doing the work - the same
   * way round as the ascending {@link #scanRange} did before it was given counters. The counting is lazy like
   * the iterator: a page is charged when the walk actually opens it, not when the iterator is built, so a
   * caller that stops early (the bucket-ceiling stop of issue #7724 does) is charged only for what it read.
   */
  public Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices,
      final AggregationMetrics metrics) throws IOException {
    if (getSampleCount() == 0)
      return Collections.emptyIterator();

    final int dataPageCount = getDataPageCount();

    return new Iterator<>() {
      private int      pageNum            = 1;
      private int      rowIdx             = 0;
      private BasePage currentPage        = null;
      private int      currentSampleCount = 0;
      private Object[] nextRow            = null;

      {
        advance();
      }

      private void advance() {
        nextRow = null;
        try {
          while (pageNum <= dataPageCount) {
            if (currentPage == null) {
              currentPage = database.getTransaction().getPage(new PageId(database, fileId, pageNum), pageSize);
              currentSampleCount = currentPage.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
              rowIdx = 0;

              if (currentSampleCount == 0) {
                currentPage = null;
                pageNum++;
                continue;
              }

              final long pageMinTs = currentPage.readLong(DATA_MIN_TS_OFFSET);
              final long pageMaxTs = currentPage.readLong(DATA_MAX_TS_OFFSET);
              if (pageMaxTs < fromTs || pageMinTs > toTs) {
                if (metrics != null)
                  metrics.addSkippedPage();
                currentPage = null;
                pageNum++;
                continue;
              }

              if (metrics != null)
                metrics.addScannedPage();
            }

            while (rowIdx < currentSampleCount) {
              final int rowOffset = DATA_ROWS_OFFSET + rowIdx * rowSize;
              final long ts = currentPage.readLong(rowOffset);
              rowIdx++;

              if (ts >= fromTs && ts <= toTs) {
                nextRow = readRow(currentPage, rowOffset, columnIndices);
                if (metrics != null)
                  metrics.addMaterializedRows(1);
                return;
              }
            }

            currentPage = null;
            pageNum++;
          }
        } catch (final IOException e) {
          throw new DatabaseOperationException("Error iterating TimeSeries bucket pages", e);
        }
      }

      @Override
      public boolean hasNext() {
        return nextRow != null;
      }

      @Override
      public Object[] next() {
        if (nextRow == null)
          throw new NoSuchElementException();
        final Object[] result = nextRow;
        advance();
        return result;
      }
    };
  }

  /**
   * Returns the total sample count stored in this bucket, or 0 when the file carries no header page.
   */
  public long getSampleCount() throws IOException {
    final BasePage headerPage = readHeaderPage();
    return headerPage == null ? 0 : headerPage.readLong(HEADER_SAMPLE_COUNT_OFFSET);
  }

  /**
   * Returns the minimum timestamp across all samples, or {@link Long#MAX_VALUE} when there is none - the same
   * empty marker {@link #initHeaderPage()} writes and {@link #clearDataPages()} restores, so a bucket with no
   * header page yet answers exactly like an initialised empty one instead of claiming the epoch.
   */
  public long getMinTimestamp() throws IOException {
    final BasePage headerPage = readHeaderPage();
    return headerPage == null ? Long.MAX_VALUE : headerPage.readLong(HEADER_MIN_TS_OFFSET);
  }

  /**
   * Returns the maximum timestamp across all samples, or {@link Long#MIN_VALUE} when there is none (see
   * {@link #getMinTimestamp()} for why that, and not 0).
   */
  public long getMaxTimestamp() throws IOException {
    final BasePage headerPage = readHeaderPage();
    return headerPage == null ? Long.MIN_VALUE : headerPage.readLong(HEADER_MAX_TS_OFFSET);
  }

  /**
   * Returns {@code {min, max}} timestamps from a SINGLE header-page read, so the pair is a consistent
   * snapshot rather than two independently-timed reads, and callers that need both - the flat-window
   * sizing scan in {@code TimeSeriesEngine.aggregateMulti} - pay one page lookup instead of two.
   * An empty bucket answers with the same markers {@link #getMinTimestamp()} and {@link #getMaxTimestamp()}
   * return on their own, i.e. {@code {Long.MAX_VALUE, Long.MIN_VALUE}}.
   */
  public long[] getMinMaxTimestamps() throws IOException {
    final BasePage headerPage = readHeaderPage();
    if (headerPage == null)
      return new long[] { Long.MAX_VALUE, Long.MIN_VALUE };
    return new long[] { headerPage.readLong(HEADER_MIN_TS_OFFSET), headerPage.readLong(HEADER_MAX_TS_OFFSET) };
  }

  /**
   * Returns the number of data pages (excluding header page), or 0 when the file carries no header page.
   */
  public int getDataPageCount() throws IOException {
    final BasePage headerPage = readHeaderPage();
    return headerPage == null ? 0 : headerPage.readInt(HEADER_DATA_PAGE_COUNT);
  }

  /**
   * Sets the compaction-in-progress flag. Used for crash-safe compaction.
   */
  public void setCompactionInProgress(final boolean inProgress) throws IOException {
    final TransactionContext tx = database.getTransaction();
    final MutablePage headerPage = tx.getPageToModify(new PageId(database, fileId, 0), pageSize, false);
    headerPage.writeByte(HEADER_COMPACTION_FLAG, (byte) (inProgress ? 1 : 0));
  }

  /**
   * Waits, at most {@code timeoutMs}, until no entry of another node that the replication layer has accepted but this node has
   * not applied yet holds a version of the header page (issue #12470): every append touches it, so a commit of it - the compaction
   * flag - is refused for as long as one is in flight. See {@code PageManager.awaitReservedVersionApplied}.
   *
   * @return {@code false} when the wait gave up, {@code true} otherwise (always at once off a replicated leader)
   */
  boolean awaitHeaderPageApplied(final long timeoutMs) throws IOException {
    return database.getPageManager().awaitReservedVersionApplied(new PageId(database, fileId, 0), pageSize, timeoutMs);
  }

  /**
   * Returns true if a compaction was in progress (crash recovery check). A file with no header page has
   * nothing to recover, so it answers false.
   */
  public boolean isCompactionInProgress() throws IOException {
    final BasePage headerPage = readHeaderPage();
    return headerPage != null && headerPage.readByte(HEADER_COMPACTION_FLAG) == 1;
  }

  /**
   * Gets the compaction watermark (sealed store file offset), or 0 - what {@link #initHeaderPage()} writes -
   * when the file carries no header page.
   */
  public long getCompactionWatermark() throws IOException {
    final BasePage headerPage = readHeaderPage();
    return headerPage == null ? 0L : headerPage.readLong(HEADER_COMPACTION_WATERMARK);
  }

  /**
   * Sets the compaction watermark.
   */
  public void setCompactionWatermark(final long watermark) throws IOException {
    final TransactionContext tx = database.getTransaction();
    final MutablePage headerPage = tx.getPageToModify(new PageId(database, fileId, 0), pageSize, false);
    headerPage.writeLong(HEADER_COMPACTION_WATERMARK, watermark);
  }

  /**
   * Returns all data from the bucket as parallel arrays for compaction.
   * First array is timestamps (long[]), rest are column values.
   */
  public Object[] readAllForCompaction() throws IOException {
    final List<Object[]> allRows = scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null);
    return allRows.isEmpty() ? null : rowsToCompactionArrays(allRows);
  }

  /**
   * Reads samples from data pages 1..toPage using the current transaction.
   * <p>
   * Pages 1..toPage must be FULL (immutable): once a data page is full it is never
   * modified by {@link #appendSamples}, which always writes to the LAST page. This
   * makes it safe to read them inside a short read-only transaction that is rolled
   * back immediately after, with no MVCC conflict with concurrent writers.
   *
   * @param toPage last data page to read (inclusive); must be ≥ 1
   *
   * @return parallel arrays [long[] timestamps, Object[] col1, ...], or null if empty
   */
  public Object[] readFullPagesForCompaction(final int toPage) throws IOException {
    return readPagesRangeForCompaction(1, toPage);
  }

  /**
   * Reads samples from data pages fromPage..toPage using the current transaction.
   * Compaction calls it one window of pages at a time, so the caller decides how many samples it holds at once.
   * The samples are decoded straight into the column arrays it returns, with no intermediate row per sample.
   *
   * @param fromPage first data page to read (inclusive, ≥ 1)
   * @param toPage   last data page to read (inclusive, ≥ fromPage)
   *
   * @return parallel arrays [long[] timestamps, Object[] col1, ...], or null if empty
   */
  public Object[] readPagesRangeForCompaction(final int fromPage, final int toPage) throws IOException {
    if (toPage < fromPage)
      return null;
    final TransactionContext tx = database.getTransaction();
    final BasePage[] pages = new BasePage[toPage - fromPage + 1];
    int total = 0;
    for (int pageNum = fromPage; pageNum <= toPage; pageNum++) {
      final BasePage page = tx.getPage(new PageId(database, fileId, pageNum), pageSize);
      pages[pageNum - fromPage] = page;
      total += page.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
    }
    if (total == 0)
      return null;
    if (total > largestCompactionRead)
      largestCompactionRead = total;

    final int totalCols = columns.size();
    final long[] timestamps = new long[total];
    final Object[] result = new Object[totalCols];
    result[0] = timestamps;
    final Object[][] colArrays = new Object[totalCols - 1][];
    for (int c = 0; c < colArrays.length; c++) {
      colArrays[c] = new Object[total];
      result[c + 1] = colArrays[c];
    }

    int index = 0;
    for (final BasePage page : pages) {
      final int sampleCount = page.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      for (int row = 0; row < sampleCount; row++)
        readRowInto(page, DATA_ROWS_OFFSET + row * rowSize, timestamps, colArrays, index++);
    }
    return result;
  }

  /**
   * The most samples one {@link #readPagesRangeForCompaction} call has decoded at once in the life of this bucket: what a
   * compaction holds of the mutable pages at a time. Read by tests.
   */
  int getLargestCompactionRead() {
    return largestCompactionRead;
  }

  /**
   * Clears data pages 1..upToPage and recomputes header stats from the remaining pages.
   * Pages are physically kept for reuse but have their sample counts reset to 0.
   * Called by lock-free compaction to clear only the pages that were compacted,
   * leaving newer pages (upToPage+1..dataPageCount) intact.
   *
   * @param upToPage last page number to clear (inclusive); must be ≥ 1
   */
  public void clearDataPagesUpTo(final int upToPage) throws IOException {
    final TransactionContext tx = database.getTransaction();
    final MutablePage headerPage = tx.getPageToModify(new PageId(database, fileId, 0), pageSize, false);

    // Clear pages 1..upToPage
    for (int p = 1; p <= upToPage; p++) {
      final MutablePage dataPage = tx.getPageToModify(new PageId(database, fileId, p), pageSize, false);
      dataPage.writeShort(DATA_SAMPLE_COUNT_OFFSET, (short) 0);
      dataPage.writeLong(DATA_MIN_TS_OFFSET, Long.MAX_VALUE);
      dataPage.writeLong(DATA_MAX_TS_OFFSET, Long.MIN_VALUE);
    }

    // Recompute header stats from the remaining pages (upToPage+1..totalDataPages)
    writeHeaderCountersFromPages(tx, headerPage, upToPage + 1, headerPage.readInt(HEADER_DATA_PAGE_COUNT));
    // Keep HEADER_DATA_PAGE_COUNT unchanged so cleared pages can be reused by new inserts
  }

  /**
   * Writes the header counters (sample count, min and max timestamp) as the sum and the extremes of the headers of data pages
   * {@code fromPage..toPage}, read through the transaction so a page it modified is read as modified.
   */
  private void writeHeaderCountersFromPages(final TransactionContext tx, final MutablePage headerPage, final int fromPage,
      final int toPage) throws IOException {
    long sampleCount = 0;
    long minTs = Long.MAX_VALUE;
    long maxTs = Long.MIN_VALUE;
    for (int p = fromPage; p <= toPage; p++) {
      final BasePage page = tx.getPage(new PageId(database, fileId, p), pageSize);
      final int count = page.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      if (count > 0) {
        sampleCount += count;
        final long pMin = page.readLong(DATA_MIN_TS_OFFSET);
        final long pMax = page.readLong(DATA_MAX_TS_OFFSET);
        if (pMin < minTs)
          minTs = pMin;
        if (pMax > maxTs)
          maxTs = pMax;
      }
    }
    writeHeaderCounters(headerPage, sampleCount, minTs, maxTs);
  }

  /**
   * Clears all data pages after compaction.
   * O(1): only the header page is touched; physical data pages remain allocated on disk
   * and will be transparently reused as new samples arrive.
   * {@link #getOrCreateActiveDataPage} uses {@code HEADER_DATA_PAGE_COUNT} (not the physical
   * page count) to locate the current write position, so after this reset it starts from
   * page 1 again, reinitialising its sample-count field on the first write.
   */
  public void clearDataPages() throws IOException {
    final TransactionContext tx = database.getTransaction();
    final MutablePage headerPage = tx.getPageToModify(new PageId(database, fileId, 0), pageSize, false);
    writeHeaderCounters(headerPage, 0L, Long.MAX_VALUE, Long.MIN_VALUE);
    headerPage.writeInt(HEADER_DATA_PAGE_COUNT, 0);
    // Physical pages are not touched: committing a single header page is O(1) regardless
    // of how many data pages were previously allocated, preventing OOM on large datasets.
  }

  /**
   * Removes from the data pages every sample whose timestamp is in {@code [fromTs, toTs]} and whose tags satisfy {@code tagFilter}
   * (issue #10342), in the CURRENT transaction, which the caller commits: it commits whole or not at all.
   * <p>
   * <b>The pages are compacted in place.</b> A row is fixed-width and holds everything it has - the timestamp, the null bitmap, the
   * dictionary ids of the tags, the values - so a row that stays is moved, byte for byte, over the rows removed before it, from its
   * page to the page it lands on, which is never a later one. Nothing is decoded, boxed or interned, and nothing is held: the heap
   * this takes is one row, whatever the bucket's size or its compaction threshold. A page before the first removed row is not
   * written, and pages the rows no longer reach are given up by lowering the page count in the header, as {@link #clearDataPages()}
   * gives them up; they are reused by the appends that follow.
   * <p>
   * Nothing is written when no sample matches. A range that misses the bucket's own min/max timestamps, which the header holds,
   * ends the call before a page is read, a page whose own min/max or tags rule it out is not read row by row, and deleting everything
   * ({@code Long.MIN_VALUE .. Long.MAX_VALUE}, no filter) reads nothing and touches only the header page.
   * <p>
   * The caller keeps appends and compactions out ({@code TimeSeriesShard}'s compaction write lock): the pages read here are the pages
   * moved below.
   *
   * @param tagFilter the tag conditions, or {@code null} for any tags
   *
   * @return how many samples were removed
   */
  public long deleteSamples(final long fromTs, final long toTs, final TagFilter tagFilter) throws IOException {
    if (fromTs > toTs)
      return 0L;

    if (fromTs == Long.MIN_VALUE && toTs == Long.MAX_VALUE && tagFilter == null) {
      final long all = getSampleCount();
      if (all > 0)
        clearDataPages();
      return all;
    }

    final long[] bounds = getMinMaxTimestamps();
    if (bounds[1] < fromTs || bounds[0] > toTs)
      return 0L;

    final TagMatcher[] matchers = tagFilter == null ? null : buildTagMatchers(tagFilter);
    if (tagFilter != null && matchers == null)
      // A condition no value in the dictionary can satisfy: nothing can match.
      return 0L;
    // Read before any page is fetched: see summaryGeneration
    final long generation = summaryGeneration.get();

    final TransactionContext tx = database.getTransaction();
    final int dataPageCount = getDataPageCount();

    // The first row to remove: the pages before it stay as they are, and the rows before it on its own page stay where they are
    int firstPage = 0;
    int firstRow = 0;
    search:
    for (int pageNum = 1; pageNum <= dataPageCount; pageNum++) {
      final BasePage page = tx.getPage(new PageId(database, fileId, pageNum), pageSize);
      final int sampleCount = page.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      if (sampleCount == 0 || page.readLong(DATA_MAX_TS_OFFSET) < fromTs || page.readLong(DATA_MIN_TS_OFFSET) > toTs)
        continue;
      if (matchers != null && !pageMayHoldTags(page, pageNum, sampleCount, matchers, generation))
        continue;
      for (int row = 0; row < sampleCount; row++)
        if (isDoomed(page, DATA_ROWS_OFFSET + row * rowSize, fromTs, toTs, matchers)) {
          firstPage = pageNum;
          firstRow = row;
          break search;
        }
    }
    if (firstPage == 0)
      return 0L;

    final MutablePage headerPage = tx.getPageToModify(new PageId(database, fileId, 0), pageSize, false);
    final int maxSamplesPerPage = getMaxSamplesPerPage();
    final byte[] rowBytes = new byte[rowSize];

    // The page the rows that stay are written to, and how many it holds. It is never ahead of the page being read, and on that page
    // never ahead of the row being read, so a row is moved only over rows that were read already: reading from the page and writing
    // to it needs no copy of either. The rows of the first page before the first removed row are already in place.
    int destPageNum = firstPage;
    MutablePage dest = tx.getPageToModify(new PageId(database, fileId, destPageNum), pageSize, false);
    int destRows = firstRow;
    long destMin = Long.MAX_VALUE;
    long destMax = Long.MIN_VALUE;
    for (int row = 0; row < firstRow; row++) {
      final long ts = dest.readLong(DATA_ROWS_OFFSET + row * rowSize);
      if (ts < destMin)
        destMin = ts;
      if (ts > destMax)
        destMax = ts;
    }

    long deleted = 0L;
    for (int pageNum = firstPage; pageNum <= dataPageCount; pageNum++) {
      // The first page is read as modified (it is the page being written); a later one is read as it is committed, even when the
      // destination reaches it while it is being read: the modified copy is a copy, and the rows ahead of the cursor are the same
      final BasePage source = pageNum == firstPage ? dest : tx.getPage(new PageId(database, fileId, pageNum), pageSize);
      final int sampleCount = source.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      for (int row = pageNum == firstPage ? firstRow : 0; row < sampleCount; row++) {
        final int sourceOffset = DATA_ROWS_OFFSET + row * rowSize;
        if (isDoomed(source, sourceOffset, fromTs, toTs, matchers)) {
          deleted++;
          continue;
        }
        if (destRows == maxSamplesPerPage) {
          flushDataPageHeader(dest, destRows, destMin, destMax);
          dest = tx.getPageToModify(new PageId(database, fileId, ++destPageNum), pageSize, false);
          destRows = 0;
          destMin = Long.MAX_VALUE;
          destMax = Long.MIN_VALUE;
        }
        final long ts = source.readLong(sourceOffset);
        source.readByteArray(sourceOffset, rowBytes);
        dest.writeByteArray(DATA_ROWS_OFFSET + destRows * rowSize, rowBytes);
        destRows++;
        if (ts < destMin)
          destMin = ts;
        if (ts > destMax)
          destMax = ts;
      }
    }

    // The last page written holds rows, or it is the first page and nothing stays on it: then it is given up like the pages after it
    final int newPageCount;
    if (destRows > 0) {
      flushDataPageHeader(dest, destRows, destMin, destMax);
      newPageCount = destPageNum;
    } else
      newPageCount = destPageNum - 1;

    headerPage.writeInt(HEADER_DATA_PAGE_COUNT, newPageCount);
    writeHeaderCountersFromPages(tx, headerPage, 1, newPageCount);
    return deleted;
  }

  /** Whether the row at {@code rowOffset} of the page is in the time range and satisfies the prepared tag conditions. */
  private boolean isDoomed(final BasePage page, final int rowOffset, final long fromTs, final long toTs, final TagMatcher[] matchers) {
    final long ts = page.readLong(rowOffset);
    return ts >= fromTs && ts <= toTs && (matchers == null || matchesTagFilter(page, rowOffset, matchers));
  }

  public List<ColumnDefinition> getColumns() {
    return columns;
  }

  /**
   * Returns the fixed stride, in bytes, that one sample occupies in a data page.
   * <p>
   * A dictionary-encoded TAG column contributes exactly {@code DICT_ID_SIZE}, so the stride matches
   * what the row actually costs. An inline STRING column - any STRING FIELD, and every STRING column
   * of a format-version-0 bucket - still reserves {@code 2 + MAX_STRING_BYTES} while writing itself
   * packed, which is the amplification issue #5519 reported.
   */
  public int getRowSize() {
    return rowSize;
  }

  /**
   * Returns the tag dictionary backing this bucket's TAG columns, or {@code null} for a
   * format-version-0 bucket that stores them inline.
   */
  public TimeSeriesTagDictionary getTagDictionary() {
    return tagDictionary;
  }

  /**
   * Returns the maximum number of samples that fit in one data page.
   */
  public int getMaxSamplesPerPage() {
    return (pageSize - BasePage.PAGE_HEADER_SIZE - DATA_ROWS_OFFSET) / rowSize;
  }

  // --- Private helpers ---

  /**
   * Resolves the header page (page 0) for reading, or returns {@code null} when this file carries none.
   * Every header reader goes through here so the answer to "is there a header?" is given once and given the
   * same way (issue #6283); a reader that asks the transaction directly gets neither half of this right.
   * <p>
   * <b>It must not fabricate the page.</b> {@code tx.getPage()} resolves with {@code createIfNotExists=true}, so on
   * a file with no page 0 it does not report absence - it invents a zero-filled page, caches it, and reads zeros
   * out of it. That phantom is exactly what {@code TimeSeriesTagDictionary.readStoredHeader()} was built to avoid
   * (issue #6198), and reading a real 0 out of it is worse than an exception: for min/max timestamp, 0 is a
   * perfectly legal value.
   * <p>
   * <b>Nor may it gate on {@link #getTotalPages()}</b>, which two of these readers used to do. That counter is
   * per-instance: it is seeded at construction, from the file and (since issue #12101) the flush queue, and
   * afterwards only the component registered with the schema gets it bumped at commit, so it under-reports for
   * an instance built before another one committed pages - conflating "this instance has seen nothing" with "the
   * file holds nothing" (issue #6198 again). The magic in page 0 has no such blind spot.
   * <p>
   * The active transaction's own page set comes first: it holds the copy this transaction must read - one it
   * modified, or the page {@link #initHeaderPage()} added and has not committed yet - and neither is visible to
   * the page manager. When the probe below does find the page, it is re-resolved through the transaction so the
   * read takes part in its isolation like every other page read of this bucket; that second call is a read-cache
   * hit, the page having just been loaded.
   */
  private BasePage readHeaderPage() throws IOException {
    final BasePage headerPage = readPageIfPresent(0);
    return headerPage != null && headerPage.readInt(HEADER_MAGIC_OFFSET) == MAGIC_VALUE ? headerPage : null;
  }

  /**
   * Resolves one page of this bucket for reading, or {@code null} when the file does not carry it. The two rules
   * {@link #readHeaderPage()} documents at length - never fabricate the page, never gate on {@link #getTotalPages()}
   * - are properties of this resolution and not of page 0, so they live here and page 0 only adds the magic test
   * on top.
   */
  private BasePage readPageIfPresent(final int pageNumber) throws IOException {
    final PageId pageId = new PageId(database, fileId, pageNumber);
    final TransactionContext tx = database.getTransactionIfExists();
    final boolean inTransaction = tx != null && tx.isActive();

    BasePage page;
    if (inTransaction && tx.hasPageForRecord(pageId))
      page = tx.getPage(pageId, pageSize);
    else {
      // (isNew=true, createIfNotExists=false): the pair that answers "absent" with null instead of creating the
      // page, as TimeSeriesTagDictionary.readStoredHeader() does. With isNew=false the page manager would throw
      // on a page that is not there.
      page = database.getPageManager().getImmutablePage(pageId, pageSize, true, false);
      if (page != null && inTransaction)
        page = tx.getPage(pageId, pageSize);
    }

    return page;
  }

  /**
   * Validates everything the mutable row format asserts about itself and returns one line per problem, empty when
   * there is none - the shape {@code IndexInternal.checkIntegrity()} uses, so {@code DatabaseChecker} folds the
   * answers of every storage kind the same way (issue #6340).
   * <p>
   * <b>The counters are the point.</b> Page 0 declares a sample count, a min and a max timestamp and a data page
   * count, and every one of them is maintained exactly by {@link #appendSamples} and recomputed exactly by
   * {@code clearDataPagesUpTo}, so each is reconcilable against the pages themselves. That is what makes this able
   * to see the damage issue #6314 left behind: a session that wrote at the wrong stride put real rows at offsets
   * this bucket will never look at again, and the header it also wrote counts them - so the sum over the data
   * pages comes up short of the number page 0 claims, which is a statement no other reader ever makes.
   * <p>
   * Only page headers are read - 18 bytes at the front of each data page - and no row is decoded. That bounds the
   * pass at one page read per data page, which is strictly cheaper than the record scan {@code checkBuckets}
   * already runs over every record bucket.
   * <p>
   * <b>Under {@code FIX} the counters are rewritten from the pages</b> (issue #6360). This is the one repair a
   * TimeSeries file admits without a policy decision behind it: every one of the three counters is DERIVED from
   * the data pages and maintained incrementally, so recomputing them discards nothing - the pages are the data and
   * the header is only a claim about them. {@code clearDataPagesUpTo} already recomputes exactly these three the
   * same way on every retention pass. Nothing else here is repairable: a missing header magic, a wrong format
   * version or a column count that disagrees with the schema all mean the ROWS cannot be located, and inventing a
   * header for them would fabricate data rather than recover it.
   * <p>
   * A repairing call needs an active transaction and leaves it open - see {@link #repairHeaderCounters}.
   */
  public TimeSeriesIntegrity.Outcome checkIntegrity(final TimeSeriesIntegrity.Options options) throws IOException {
    final List<String> problems = new ArrayList<>();
    final List<String> repairs = new ArrayList<>();

    final long fileSize = file.getSizeBetweenAppends();
    if (fileSize % pageSize != 0)
      problems.add("the file is " + fileSize + " bytes, which is not a whole number of " + pageSize
          + "-byte pages: it was written at a different page size, or its tail was truncated");

    final BasePage headerPage = readHeaderPage();
    if (headerPage == null) {
      if (fileSize > 0)
        problems.add("the file holds " + fileSize + " bytes but page 0 does not carry the 'TSBC' magic: the header "
            + "page is missing or was overwritten, so nothing can say what the rest of the file holds");
      return new TimeSeriesIntegrity.Outcome(problems, repairs);
    }

    final int formatVersion = headerPage.readByte(HEADER_FORMAT_VERSION_OFFSET) & 0xFF;
    if (formatVersion != version)
      problems.add("page 0 declares mutable row format version " + formatVersion + " but the file name says version "
          + version + ": the two decide whether a TAG column is a 4-byte dictionary id or an inline string");

    final int declaredColumns = headerPage.readShort(HEADER_COLUMN_COUNT_OFFSET) & 0xFFFF;
    if (!columns.isEmpty() && declaredColumns != columns.size())
      problems.add("page 0 declares " + declaredColumns + " column(s) but the schema declares " + columns.size());

    final int dataPageCount = headerPage.readInt(HEADER_DATA_PAGE_COUNT);
    if (dataPageCount < 0) {
      problems.add("page 0 declares a negative data page count of " + dataPageCount);
      return new TimeSeriesIntegrity.Outcome(problems, repairs);
    }

    final long declaredSamples = headerPage.readLong(HEADER_SAMPLE_COUNT_OFFSET);
    final long declaredMinTs = headerPage.readLong(HEADER_MIN_TS_OFFSET);
    final long declaredMaxTs = headerPage.readLong(HEADER_MAX_TS_OFFSET);

    // A component-factory stub has no columns until the type hands them over, and without them there is no stride
    // and so no per-page sample ceiling to test against. The counters below are still reconcilable.
    final int maxSamplesPerPage = columns.isEmpty() ? -1 : getMaxSamplesPerPage();

    long samples = 0;
    long minTs = Long.MAX_VALUE;
    long maxTs = Long.MIN_VALUE;
    // Whether every page page 0 announces was actually read. The three totals below are statements about ALL of
    // them, so a walk that stopped at page N cannot make any of them: what it accumulated is a prefix, and
    // reporting a prefix as the whole restates one finding as four.
    boolean walkedEveryPage = true;
    for (int pageNumber = 1; pageNumber <= dataPageCount; pageNumber++) {
      final BasePage dataPage = readPageIfPresent(pageNumber);
      if (dataPage == null) {
        problems.add("page 0 declares " + dataPageCount + " data page(s) but page " + pageNumber
            + " is not in the file: the samples it should hold are unreadable");
        walkedEveryPage = false;
        break;
      }

      final int count = dataPage.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      if (maxSamplesPerPage > 0 && count > maxSamplesPerPage) {
        problems.add("data page " + pageNumber + " declares " + count + " sample(s), more than the "
            + maxSamplesPerPage + " a " + pageSize + "-byte page holds at this type's " + rowSize + "-byte stride");
        // The count is not usable, so neither is any total it would go into.
        walkedEveryPage = false;
        continue;
      }

      samples += count;
      if (count == 0)
        continue;

      final long pageMinTs = dataPage.readLong(DATA_MIN_TS_OFFSET);
      final long pageMaxTs = dataPage.readLong(DATA_MAX_TS_OFFSET);
      if (pageMinTs > pageMaxTs) {
        problems.add("data page " + pageNumber + " declares min timestamp " + pageMinTs + " above its max timestamp "
            + pageMaxTs);
        walkedEveryPage = false;
        continue;
      }
      if (pageMinTs < minTs)
        minTs = pageMinTs;
      if (pageMaxTs > maxTs)
        maxTs = pageMaxTs;
    }

    if (!walkedEveryPage)
      return new TimeSeriesIntegrity.Outcome(problems, repairs);

    boolean countersDisagree = false;
    if (samples != declaredSamples) {
      problems.add("page 0 declares " + declaredSamples + " sample(s) but its " + dataPageCount
          + " data page(s) hold " + samples);
      countersDisagree = true;
    }

    if (samples > 0) {
      if (declaredMinTs != minTs) {
        problems.add("page 0 declares min timestamp " + declaredMinTs + " but its data pages hold " + minTs);
        countersDisagree = true;
      }
      if (declaredMaxTs != maxTs) {
        problems.add("page 0 declares max timestamp " + declaredMaxTs + " but its data pages hold " + maxTs);
        countersDisagree = true;
      }
    }

    if (options.fix() && countersDisagree) {
      repairHeaderCounters(samples, minTs, maxTs);
      repairs.add("rewrote page 0's counters from its " + dataPageCount + " data page(s): " + samples + " sample(s)"
          + (samples > 0 ? ", timestamps " + minTs + ".." + maxTs : ""));
    }

    return new TimeSeriesIntegrity.Outcome(problems, repairs);
  }

  /**
   * Report-only overload for callers that only want the findings - the shape this had before #6360.
   */
  public List<String> checkIntegrity() throws IOException {
    return checkIntegrity(TimeSeriesIntegrity.Options.REPORT_ONLY).problems();
  }

  /**
   * Writes back the three counters {@link #checkIntegrity(TimeSeriesIntegrity.Options)} recomputed from the data
   * pages. Same three fields, and the same values for an empty bucket, that {@code clearDataPages} writes.
   * <p>
   * <b>Writes into the CALLER's transaction and does not commit.</b> {@link TimeSeriesShard} owns the begin and
   * the commit because under HA the commit has to happen with the compaction read lock already released - the same
   * rule {@code TimeSeriesShard.appendSamples} documents at length, and for the same reason: a leader's commit
   * waits for the active recording session, and a compaction holding one is waiting for that very lock.
   */
  void repairHeaderCounters(final long samples, final long minTs, final long maxTs) throws IOException {
    writeHeaderCounters(database.getWrappedDatabaseInstance().getTransaction()
        .getPageToModify(new PageId(database, fileId, 0), pageSize, false), samples, minTs, maxTs);
  }

  /**
   * Writes page 0's three derived counters: how many samples the data pages hold and the timestamp span they cover.
   * <p>
   * ONE definition (#6360), and it is the check that made it worth having. {@link #checkIntegrity} reconciles
   * against exactly these three, and its repair claimed to write them "the same way" the maintenance paths do -
   * a claim that was a comment and is now the same call. An empty bucket gets the sentinels an empty span is
   * spelled with, here rather than at four call sites that each had to remember them.
   */
  private static void writeHeaderCounters(final MutablePage headerPage, final long samples, final long minTs,
      final long maxTs) {
    headerPage.writeLong(HEADER_SAMPLE_COUNT_OFFSET, samples);
    headerPage.writeLong(HEADER_MIN_TS_OFFSET, samples > 0 ? minTs : Long.MAX_VALUE);
    headerPage.writeLong(HEADER_MAX_TS_OFFSET, samples > 0 ? maxTs : Long.MIN_VALUE);
  }

  void initHeaderPage() throws IOException {
    final TransactionContext tx = database.getTransaction();
    final MutablePage headerPage = tx.addPage(new PageId(database, fileId, 0), pageSize);
    headerPage.writeInt(HEADER_MAGIC_OFFSET, MAGIC_VALUE);
    headerPage.writeByte(HEADER_FORMAT_VERSION_OFFSET, (byte) CURRENT_VERSION);
    headerPage.writeShort(HEADER_COLUMN_COUNT_OFFSET, (short) columns.size());
    writeHeaderCounters(headerPage, 0L, Long.MAX_VALUE, Long.MIN_VALUE);
    headerPage.writeByte(HEADER_COMPACTION_FLAG, (byte) 0);
    headerPage.writeLong(HEADER_COMPACTION_WATERMARK, 0L);
    headerPage.writeInt(HEADER_DATA_PAGE_COUNT, 0);
    pageCount.set(1);
  }

  private MutablePage getOrCreateActiveDataPage(final TransactionContext tx, final MutablePage headerPage) throws IOException {
    // Use the logical page count from the header, NOT getTotalPages() (physical).
    // After clearDataPages() resets HEADER_DATA_PAGE_COUNT to 0, the physical pages
    // still exist on disk; we transparently reuse them starting from page 1, avoiding
    // allocating new pages and avoiding wasted space.
    final int dataPageCount = headerPage.readInt(HEADER_DATA_PAGE_COUNT);

    if (dataPageCount > 0) {
      // Check if the last logical data page has room
      final MutablePage lastPage = tx.getPageToModify(new PageId(database, fileId, dataPageCount), pageSize, false);
      final int sampleCount = lastPage.readShort(DATA_SAMPLE_COUNT_OFFSET) & 0xFFFF;
      if (sampleCount < getMaxSamplesPerPage())
        return lastPage;
    }

    // Need a new (or reused) data page
    final int newPageNum = dataPageCount + 1;
    final MutablePage newPage;
    if (newPageNum < getTotalPages()) {
      // Physical page already exists — reuse it (typical after compaction clears the header)
      newPage = tx.getPageToModify(new PageId(database, fileId, newPageNum), pageSize, false);
    } else {
      // Physical page does not yet exist — allocate it
      newPage = tx.addPage(new PageId(database, fileId, newPageNum), pageSize);
      pageCount.incrementAndGet();
    }
    // Initialise the page (old data bytes beyond sample-count are ignored by readers)
    newPage.writeShort(DATA_SAMPLE_COUNT_OFFSET, (short) 0);
    newPage.writeLong(DATA_MIN_TS_OFFSET, Long.MAX_VALUE);
    newPage.writeLong(DATA_MAX_TS_OFFSET, Long.MIN_VALUE);

    headerPage.writeInt(HEADER_DATA_PAGE_COUNT, newPageNum);
    return newPage;
  }

  /**
   * Writes the raw bits of a fixed-width column in exactly the {@code fixedSize} bytes
   * {@link ColumnDefinition#getFixedSize()} reserves in the row stride, and returns the bytes written.
   * The two must agree: a column that wrote more than it reserved used to overrun its neighbours in
   * the row (issue #5475).
   */
  private static int writeRawValue(final MutablePage page, final int offset, final int fixedSize, final long raw) {
    switch (fixedSize) {
    case 8 -> page.writeLong(offset, raw);
    case 4 -> page.writeInt(offset, (int) raw);
    case 2 -> page.writeShort(offset, (short) raw);
    case 1 -> page.writeByte(offset, (byte) raw);
    default -> throw new IllegalStateException("Unsupported fixed column width " + fixedSize);
    }
    return fixedSize;
  }

  /**
   * Reads back the raw bits {@link #writeRawValue} stored for a fixed-width column.
   */
  private static long readRawValue(final BasePage page, final int offset, final int fixedSize) {
    return switch (fixedSize) {
      case 8 -> page.readLong(offset);
      case 4 -> page.readInt(offset);
      case 2 -> page.readShort(offset);
      case 1 -> page.readByte(offset);
      default -> throw new IllegalStateException("Unsupported fixed column width " + fixedSize);
    };
  }

  /**
   * Writes a STRING column in the mutable layer as a length-prefixed UTF-8 payload and returns the
   * bytes written. {@code null} is stored as a zero-length payload.
   */
  private static int writeStringValue(final MutablePage page, final int offset, final ColumnDefinition col, final String value) {
    final byte[] bytes = value != null ? value.getBytes(StandardCharsets.UTF_8) : new byte[0];
    if (bytes.length > MAX_STRING_BYTES)
      throw new IllegalArgumentException(
          "String value exceeds max length of " + MAX_STRING_BYTES + " bytes for column '" + col.getName() + "'");
    page.writeShort(offset, (short) bytes.length);
    if (bytes.length > 0)
      page.writeByteArray(offset + 2, bytes);
    return 2 + bytes.length;
  }

  private Object[] readRow(final BasePage page, final int rowOffset, final int[] columnIndices) {
    // First element is always the timestamp
    final int resultSize = columnIndices != null ? columnIndices.length + 1 : columns.size();
    final Object[] result = new Object[resultSize];
    result[0] = page.readLong(rowOffset);

    if (columnIndices == null) {
      // Read all columns
      int colOffset = rowOffset + valuesOffset;
      int colIdx = 0;
      for (int c = 0; c < columns.size(); c++) {
        if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
          continue;
        result[colIdx + 1] = isNullAt(page, rowOffset, colIdx) ? null : readColumnValue(page, colOffset, columns.get(c), colIdx);
        colOffset += getColumnStorageSize(page, colOffset, columns.get(c), colIdx);
        colIdx++;
      }
    } else {
      // Read specific columns by index
      int colOffset = rowOffset + valuesOffset;
      int colIdx = 0;
      int resultIdx = 1;
      for (int c = 0; c < columns.size(); c++) {
        if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
          continue;
        if (isInArray(colIdx, columnIndices)) {
          result[resultIdx++] = isNullAt(page, rowOffset, colIdx) ? null : readColumnValue(page, colOffset, columns.get(c), colIdx);
        }
        colOffset += getColumnStorageSize(page, colOffset, columns.get(c), colIdx);
        colIdx++;
      }
    }
    return result;
  }

  /**
   * {@link #readRow} of every column, written at {@code index} of the compaction column arrays instead of into a row of its own.
   */
  private void readRowInto(final BasePage page, final int rowOffset, final long[] timestamps, final Object[][] colArrays,
      final int index) {
    timestamps[index] = page.readLong(rowOffset);
    int colOffset = rowOffset + valuesOffset;
    int colIdx = 0;
    for (int c = 0; c < columns.size(); c++) {
      final ColumnDefinition col = columns.get(c);
      if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      colArrays[colIdx][index] = isNullAt(page, rowOffset, colIdx) ? null : readColumnValue(page, colOffset, col, colIdx);
      colOffset += getColumnStorageSize(page, colOffset, col, colIdx);
      colIdx++;
    }
  }

  /**
   * Whether the row at {@code rowOffset} carries no value for the column at ordinal {@code colIdx}: its bit in the row's null
   * bitmap (format version 2, issue #9721). Always false for a column without a bit and for a row format without a bitmap.
   */
  private boolean isNullAt(final BasePage page, final int rowOffset, final int colIdx) {
    final int nullBit = nullBits[colIdx];
    return nullBit >= 0 && (page.readByte(rowOffset + 8 + (nullBit >>> 3)) & (1 << (nullBit & 7))) != 0;
  }

  /**
   * Reads one column value, mirroring {@link #writeRawValue}/{@link #writeStringValue} exactly: same
   * width table on the way out as on the way in, and the boxing delegated to
   * {@link ColumnDefinition#boxRaw(long)} so the mutable and sealed layers cannot return different
   * Java types for the same declared column (issue #5475).
   */
  private Object readColumnValue(final BasePage page, final int offset, final ColumnDefinition col, final int colIdx) {
    if (dictEncoded[colIdx])
      // The shared String instance, so a scan of millions of rows no longer allocates one per tag.
      return tagDictionary.getById(page.readInt(offset));

    final int fixedSize = col.getFixedSize();
    if (fixedSize > 0)
      return col.boxRaw(readRawValue(page, offset, fixedSize));

    final int len = page.readShort(offset) & 0xFFFF;
    if (len == 0)
      return col.getDataType() == Type.STRING ? "" : null;

    final byte[] bytes = new byte[len];
    page.readByteArray(offset + 2, bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private int getColumnStorageSize(final BasePage page, final int offset, final ColumnDefinition col, final int colIdx) {
    if (dictEncoded[colIdx])
      return DICT_ID_SIZE;
    final int fixed = col.getFixedSize();
    if (fixed > 0)
      return fixed;
    // STRING: 2-byte length prefix + data
    return 2 + (page.readShort(offset) & 0xFFFF);
  }

  /**
   * Sums the per-column widths the read and write loops walk. Must be called after {@link #dictEncoded}
   * is resolved: the stride and the cursor advance have to agree column for column, or a row overruns
   * its neighbours (the defect behind issue #5475).
   */
  private int calculateRowSize(final List<ColumnDefinition> columns) {
    int size = valuesOffset; // timestamp (always 8 bytes) and the null bitmap, if any
    int colIdx = 0;
    for (final ColumnDefinition col : columns) {
      if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      final int fixed = col.getFixedSize();
      if (dictEncoded[colIdx])
        size += DICT_ID_SIZE;
      else if (fixed > 0)
        size += fixed;
      else
        size += 2 + MAX_STRING_BYTES; // max STRING: 2-byte length prefix + max payload
      colIdx++;
    }
    return size;
  }

  private static boolean isInArray(final int value, final int[] array) {
    for (final int v : array)
      if (v == value)
        return true;
    return false;
  }

  /**
   * Converts a list of sample rows into the parallel-array format expected by compaction.
   * First element of the returned array is long[] timestamps; subsequent elements are
   * Object[] column value arrays, one per non-timestamp column.
   */
  private Object[] rowsToCompactionArrays(final List<Object[]> allRows) {
    final int size = allRows.size();
    final int totalCols = columns.size();
    final long[] timestamps = new long[size];
    final Object[][] colArrays = new Object[totalCols - 1][];

    int colIdx = 0;
    for (int c = 0; c < totalCols; c++) {
      if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      colArrays[colIdx] = new Object[size];
      colIdx++;
    }

    for (int i = 0; i < size; i++) {
      final Object[] row = allRows.get(i);
      timestamps[i] = (long) row[0];
      for (int c = 1; c < row.length; c++)
        colArrays[c - 1][i] = row[c];
    }

    final Object[] result = new Object[totalCols];
    result[0] = timestamps;
    int idx = 1;
    for (final Object[] colArray : colArrays)
      result[idx++] = colArray;
    return result;
  }
}
