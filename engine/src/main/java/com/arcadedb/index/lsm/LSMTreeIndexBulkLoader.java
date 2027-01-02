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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.index.EqualNumberKeys;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

/** Builds empty LSM indexes from a bounded, globally sorted logical entry stream. */
public final class LSMTreeIndexBulkLoader implements AutoCloseable {
  private static final ThreadLocal<BuildTestHook> BUILD_TEST_HOOK              = new ThreadLocal<>();
  private static final ThreadLocal<Integer>       ENTRIES_PER_RUN_TEST_LIMIT = new ThreadLocal<>();

  /**
   * What an entry of a run retains whatever its key: the {@link Entry}, its {@link RID}, the {@link TransactionIndexContext.ComparableKey}
   * and its slot in the list of the run (with the slack of the list's growth and the copy the sort makes of it). The array of key
   * values and the values themselves are measured per key, see {@link #keyBytes}.
   */
  private static final long ENTRY_BYTES                  = 32L + 32L + 16L + 12L;
  /** What an entry whose key is shared with the entries before it retains: the same without the key, which is held once (#9291). */
  private static final long SHARED_ENTRY_BYTES           = 32L + 32L + 12L;
  /** What registering a key in the shared-key table adds to the key itself: its hash entry, its holder and its slot in the key list. */
  private static final long SHARED_KEY_TABLE_BYTES       = HeapEstimator.HASH_ENTRY_BYTES + 16L + HeapEstimator.REFERENCE_BYTES;
  /**
   * The first keys are measured one by one, then one in {@link #KEY_SAMPLE_INTERVAL}: a moving average of the keys measured stands in
   * for the others, each measure moving it by 1 in {@link #KEY_SAMPLE_SMOOTHING} of its distance, so it follows keys that change in
   * size (a plain average over the whole build lags far behind a late jump). The interval is a prime, so that it does not line up
   * with the period of a column (a power of two, a bucket count).
   */
  private static final long KEY_SAMPLE_FIRST             = 256L;
  private static final long KEY_SAMPLE_INTERVAL          = 13L;
  private static final long KEY_SAMPLE_SMOOTHING         = 16L;
  /** A measure above the average moves it faster than one below: counting a run too small is the direction that overshoots the budget. */
  private static final long KEY_SAMPLE_RISE_SMOOTHING    = 4L;
  /** A list cannot hold more, whatever the budget. */
  private static final int  MAX_ENTRIES_PER_RUN          = Integer.MAX_VALUE - 8;
  private static final int  INITIAL_RUN_CAPACITY         = 65_536;
  /** Distinct keys of the current run that are shared between entries, so a repeated key is one object and compares by identity (#9291). */
  private static final int  MAX_SHARED_KEYS_PER_RUN      = 65_536;
  private static final int  SHARING_PROBE_ENTRIES        = 32_768;
  private static final long MIN_MEMORY_BUDGET_BYTES      = 1L << 20;
  private static final long WRITER_WORKER_OVERHEAD_BYTES = 8L << 20;
  private static final int  MAX_BUFFERED_RIDS_PER_GROUP  = 256;
  private static final int  WRITER_BATCH_GROUPS          = 256;
  private static final int  WRITER_QUEUE_CAPACITY        = 8;

  private final DatabaseInternal           database;
  private final String                     indexName;
  private final long                       memoryBudgetBytes;
  private final Path                       spillDirectory;
  private final Path                       spillWorkspace;
  private final int                        mergeFanIn;
  private final int                        requestedBuildParallelism;
  private final List<Entry>                entries;
  private final Map<TransactionIndexContext.ComparableKey, SharedKey> sharedKeys    = new HashMap<>();
  private final List<TransactionIndexContext.ComparableKey>            sharedKeyList = new ArrayList<>();
  /** Whether every entry of the current run carries a shared key, so the run can be ordered by the rank of its distinct keys. */
  private       boolean                                                allKeysShared = true;
  /** Cleared for the rest of a run once its first entries show that keys hardly repeat. */
  private       boolean                                                sharingKeys   = true;
  /** Whether the key {@link #shareKey} was last asked about is one the run already holds, so the entry adds no key of its own. */
  private       boolean                                                lastKeyReused;
  /** What the entries of the current run retain, by the estimate of {@link #ENTRY_BYTES}: the run is spilled when it reaches the budget. */
  private       long                                                   runBytes;
  /** The part of {@link #runBytes} that is the shared-key table, given back when the table is dropped before the run ends. */
  private       long                                                   sharedTableBytes;
  /** The moving average of the heap the values of a key retain, and how many keys were measured. */
  private       long                                                   averageKeyBytes;
  private       long                                                   sampledKeys;
  /** The group id {@link #shareKey} assigned to the key it was last asked about, {@link Entry#NO_GROUP} when the key is not shared. */
  private       int                                                    lastKeyGroup  = Entry.NO_GROUP;
  private final BuildTestHook               buildTestHook;
  private final int                         entriesPerRunLimit;
  private final Map<Integer, LSMTreeIndex> indexesByBucket = new LinkedHashMap<>();
  private       LSMTreeIndexExternalSorter externalSorter;
  private       byte[]                     binaryKeyTypes;
  private       Boolean                    unique;
  private       long                       totalEntries;
  private       boolean                    largeIntegerKeys;
  private       long                       inMemorySortNanos;
  private       long                       finalStreamAndWriteNanos;
  private       long                       attachmentNanos;
  private       int                        admittedWriterParallelism = 1;
  private       int                        maxConcurrentWriters;
  private final AtomicInteger              completedWriterGroups = new AtomicInteger();
  /**
   * Whether the indexes this loader writes are LIVE indexes whose entries it replaces ({@link #replaceEntriesOf}) rather than
   * empty ones it fills: each one gets its new content attached even when the stream holds no entry for it, the schema is
   * saved at the swap and the compacted file it had before is retired, as a full compaction does.
   */
  private       boolean                    replacingLiveIndexes;

  public LSMTreeIndexBulkLoader(final DatabaseInternal database, final String indexName,
      final long configuredMemoryBudgetBytes, final Path spillDirectory, final int mergeFanIn) {
    this(database, indexName, configuredMemoryBudgetBytes, spillDirectory, mergeFanIn, null, 1);
  }

  public LSMTreeIndexBulkLoader(final DatabaseInternal database, final String indexName,
      final long configuredMemoryBudgetBytes, final Path spillDirectory, final int mergeFanIn,
      final Path spillWorkspace) {
    this(database, indexName, configuredMemoryBudgetBytes, spillDirectory, mergeFanIn, spillWorkspace, 1);
  }

  public LSMTreeIndexBulkLoader(final DatabaseInternal database, final String indexName,
      final long configuredMemoryBudgetBytes, final Path spillDirectory, final int mergeFanIn,
      final Path spillWorkspace, final int buildParallelism) {
    if (mergeFanIn < 2)
      throw new IllegalArgumentException("mergeFanIn must be at least 2");
    if (buildParallelism < 1)
      throw new IllegalArgumentException("buildParallelism must be at least 1");

    this.database = database;
    this.indexName = indexName;
    this.memoryBudgetBytes = resolveMemoryBudget(configuredMemoryBudgetBytes);
    this.spillDirectory = spillDirectory;
    this.spillWorkspace = spillWorkspace;
    this.mergeFanIn = mergeFanIn;
    this.requestedBuildParallelism = buildParallelism;
    this.entries = new ArrayList<>((int) Math.min(INITIAL_RUN_CAPACITY, memoryBudgetBytes / ENTRY_BYTES));
    this.buildTestHook = BUILD_TEST_HOOK.get();
    final Integer testLimit = ENTRIES_PER_RUN_TEST_LIMIT.get();
    this.entriesPerRunLimit = testLimit != null ? testLimit : MAX_ENTRIES_PER_RUN;

    LogManager.instance().log(this, Level.INFO,
        "Sorted index build '%s': memoryBudget=%s spillParent=%s mergeFanIn=%d buildParallelism=%d",
        indexName, FileUtils.getSizeAsString(memoryBudgetBytes),
        spillDirectory != null ? spillDirectory : Path.of(database.getDatabasePath()), mergeFanIn,
        requestedBuildParallelism);
  }

  public void add(final LSMTreeIndex index, final Document record) {
    final RID rid = record.getIdentity();
    if (rid == null)
      throw new IndexException("Cannot bulk-index a non-persistent record in '" + indexName + "'");

    database.getIndexer().forEachIndexKey(index, record, rawKeys -> addEntry(index, rawKeys, rid));
  }

  /**
   * Adds one entry of {@code index}: {@code rawKeys} as a write would give them to the LSM tree, {@code rid} the value it stores. The
   * entry point of the index kinds whose entries are not the property values of the record (a geospatial index stores the cells of a
   * shape, a full-text index the tokens of a text): they turn a record into entries themselves and hand them here one by one. The
   * value may be a {@link FullTextPostingRID}, whose statistics travel with it to the compacted file.
   */
  public void addEntry(final LSMTreeIndex index, final Object[] rawKeys, final RID rid) {
    if (rid == null)
      throw new IndexException("Cannot bulk-index a non-persistent record in '" + indexName + "'");
    final Object[] normalizedKeys = index.normalizeKeysForBulkBuild(rawKeys, rid);
    index.getMutableIndex().checkForNulls(normalizedKeys);
    final boolean containsNull = LSMTreeIndexAbstract.isKeyNull(normalizedKeys);
    if (containsNull && index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.SKIP)
      return;

    registerIndex(index);
    final TransactionIndexContext.ComparableKey key = shareKey(new TransactionIndexContext.ComparableKey(normalizedKeys));
    entries.add(new Entry(index, key, rid, lastKeyGroup));
    runBytes += entryBytes(key);
    totalEntries++;
    if (runBytes >= memoryBudgetBytes || entries.size() >= entriesPerRunLimit)
      spillCurrentRun();
  }

  /**
   * Makes this loader REPLACE every entry of {@code index}, a live index already serving reads and writes, with the entries
   * {@link #add} is given for it: {@link #writeCompacted()} writes them into a new compacted file and swaps it in under the
   * lock of the index, with an empty mutable file in front, exactly as a full compaction publishes its result. Until that swap
   * the index keeps answering from its previous files, and a crash before it leaves them in place: the new compacted file is
   * an orphan no mutable file claims, dropped at the next open. An index given no entry ends up empty.
   * <p>
   * The caller holds the commit locks of the index files and of the bucket it scans, so no transaction can write to either
   * between the scan and the swap.
   */
  public void replaceEntriesOf(final LSMTreeIndex index) {
    registerIndex(index);
    replacingLiveIndexes = true;
  }

  public BuildOutcome writeCompacted() {
    if (database.isTransactionActive())
      throw new IndexException("Sorted build for '" + indexName + "' requires no active transaction");

    final Map<LSMTreeIndex, BucketWriter> writers = new LinkedHashMap<>();
    boolean success = false;
    try {
      prepareSortedEntries();
      invokeBuildTestHook(BuildPhase.AFTER_SORT, null, 0);
      final long started = System.nanoTime();
      final long mergeNanosBeforeStream = getMaterializedMergeNanos();
      final long streamStarted = System.nanoTime();
      admittedWriterParallelism = selectWriterParallelism(requestedBuildParallelism, indexesByBucket.size(),
          memoryBudgetBytes, Runtime.getRuntime().availableProcessors(),
          LSMTreeIndexExternalSorter.getAvailableFileDescriptors());

      final long written;
      if (admittedWriterParallelism > 1) {
        try (BucketWriteDispatcher dispatcher = new BucketWriteDispatcher(writers, admittedWriterParallelism)) {
          written = forEachSortedGroup(dispatcher::append);
          dispatcher.complete();
          maxConcurrentWriters = dispatcher.getMaxConcurrentWriters();
        }
      } else {
        written = forEachSortedGroup((first, rids) -> appendDirect(writers, first, rids));
        maxConcurrentWriters = writers.isEmpty() ? 0 : 1;
      }
      final long streamNanos = System.nanoTime() - streamStarted;
      finalStreamAndWriteNanos += Math.max(0L,
          streamNanos - (getMaterializedMergeNanos() - mergeNanosBeforeStream));
      if (replacingLiveIndexes)
        // An index the scan found no entry for is replaced too, by an empty one: whatever it held is not in the data
        for (final LSMTreeIndex index : indexesByBucket.values())
          getOrCreateWriter(writers, index);
      invokeBuildTestHook(BuildPhase.AFTER_ENTRY_WRITES, null, 0);

      final long attachmentStarted = System.nanoTime();
      int attachedBuckets = 0;
      for (final BucketWriter writer : writers.values()) {
        writer.finishAndAttach();
        invokeBuildTestHook(BuildPhase.AFTER_BUCKET_ATTACHMENT, writer.mainIndex, ++attachedBuckets);
      }
      invokeBuildTestHook(BuildPhase.AFTER_ALL_ATTACHMENTS, null, attachedBuckets);
      attachmentNanos += System.nanoTime() - attachmentStarted;

      success = true;
      final int runCount = externalSorter != null ? externalSorter.getRunCount() : 0;
      final long spillBytes = externalSorter != null ? externalSorter.getSpilledBytes() : 0L;
      final BuildOutcome outcome = new BuildOutcome(written, writers.size(), runCount, spillBytes,
          (System.nanoTime() - started) / 1_000_000L, memoryBudgetBytes);
      LogManager.instance().log(this, Level.INFO,
          "Completed sorted index build '%s': entries=%,d bucketIndexes=%d finalRuns=%d spillBytes=%s writeMillis=%,d",
          indexName, outcome.entries(), outcome.bucketIndexes(), outcome.finalRuns(),
          FileUtils.getSizeAsString(outcome.spillBytes()), outcome.writeMillis());
      return outcome;
    } catch (final InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new IndexException("Sorted build for '" + indexName + "' was interrupted", error);
    } catch (final IndexException | DuplicatedKeyException | ValidationException error) {
      // The typed failures keep their own message and type. DuplicatedKeyException is not an IndexException, and it is
      // the one this build exists to raise: wrapped, the key and the record holding it would be two levels down the cause
      // chain instead of in the message the caller reads (issue #10382). ValidationException is a key too big for a page (#14927)
      throw error;
    } catch (final Exception error) {
      // The reason travels in the message too: a full spill directory is an IOException that would otherwise read as a
      // bare "Cannot build sorted index"
      throw new IndexException("Cannot build sorted index '" + indexName + "'"
          + (error.getMessage() != null ? ": " + error.getMessage() : ""), error);
    } finally {
      if (!success)
        for (final BucketWriter writer : writers.values())
          writer.abort();
    }
  }

  /**
   * Whether a unique build wrote the text of an integer of 16 digits or more, which can be one of the two texts of a number
   * ({@link EqualNumberKeys}).
   */
  public boolean hasLargeIntegerKeys() {
    return largeIntegerKeys;
  }

  public long size() {
    return totalEntries;
  }

  private void appendDirect(final Map<LSMTreeIndex, BucketWriter> writers, final Entry first, final RID[] rids)
      throws IOException, InterruptedException {
    final BucketWriter writer = getOrCreateWriter(writers, first.index());
    writer.append(first.key().values, rids);
    invokeBuildTestHook(BuildPhase.AFTER_BUCKET_APPEND, first.index(), completedWriterGroups.incrementAndGet());
  }

  private BucketWriter getOrCreateWriter(final Map<LSMTreeIndex, BucketWriter> writers, final LSMTreeIndex index)
      throws IOException {
    BucketWriter writer = writers.get(index);
    if (writer == null) {
      writer = new BucketWriter(index);
      writers.put(index, writer);
    }
    return writer;
  }

  private long forEachSortedGroup(final SortedGroupConsumer consumer) throws Exception {
    long processed = 0L;
    try (LSMTreeIndexExternalSorter.EntryCursor cursor = openSortedEntries()) {
      final RID[] ridBuffer = new RID[MAX_BUFFERED_RIDS_PER_GROUP];
      Entry groupFirst = null;
      Entry previousEntry = null;
      RID previousRid = null;
      int bufferedRids = 0;

      while (cursor.hasNext()) {
        final Entry current = cursor.next();
        if (Boolean.TRUE.equals(unique) && previousEntry != null
            && current.key().compareTo(previousEntry.key()) == 0
            && !LSMTreeIndexAbstract.isKeyNull(current.key().values)
            && !current.rid().equals(previousEntry.rid()))
          throw new DuplicatedKeyException(indexName, Arrays.toString(current.key().values), previousEntry.rid());
        if (!largeIntegerKeys && Boolean.TRUE.equals(unique))
          largeIntegerKeys = EqualNumberKeys.mayHaveEqualText(current.key().values);
        previousEntry = current;

        if (groupFirst == null || current.index() != groupFirst.index()
            || current.key().compareTo(groupFirst.key()) != 0) {
          if (groupFirst != null)
            processed += flushRidBuffer(consumer, groupFirst, ridBuffer, bufferedRids);
          groupFirst = current;
          previousRid = null;
          bufferedRids = 0;
        }

        if (current.rid().equals(previousRid))
          continue;

        ridBuffer[bufferedRids++] = current.rid();
        previousRid = current.rid();
        if (bufferedRids == ridBuffer.length) {
          processed += flushRidBuffer(consumer, groupFirst, ridBuffer, bufferedRids);
          bufferedRids = 0;
        }
      }

      if (groupFirst != null)
        processed += flushRidBuffer(consumer, groupFirst, ridBuffer, bufferedRids);
    }
    return processed;
  }

  private static int flushRidBuffer(final SortedGroupConsumer consumer, final Entry first, final RID[] buffer,
      final int size) throws Exception {
    if (size == 0)
      return 0;
    consumer.accept(first, Arrays.copyOf(buffer, size));
    return size;
  }

  private void prepareSortedEntries() {
    if (externalSorter != null)
      spillCurrentRun();
    else {
      final long started = System.nanoTime();
      sortRun(entries);
      inMemorySortNanos += System.nanoTime() - started;
    }
  }

  private long getMaterializedMergeNanos() {
    return externalSorter != null ? externalSorter.getMaterializedMergeNanos() : 0L;
  }

  public StageMetrics getStageMetrics() {
    return new StageMetrics(mergeFanIn, externalSorter != null ? externalSorter.getMergeFanIn() : mergeFanIn,
        requestedBuildParallelism,
        externalSorter != null ? externalSorter.getAdmittedMergeParallelism() : 1,
        externalSorter != null ? externalSorter.getMaxConcurrentMerges() : 0,
        admittedWriterParallelism, maxConcurrentWriters,
        externalSorter != null ? externalSorter.getInitialRunCount() : 0,
        externalSorter != null ? externalSorter.getRunCount() : 0,
        externalSorter != null ? externalSorter.getInitialRunEntries() : 0L,
        externalSorter != null ? externalSorter.getInitialRunBytes() : 0L,
        externalSorter != null ? externalSorter.getInitialRunNanos() : 0L,
        inMemorySortNanos,
        externalSorter != null ? externalSorter.getMaterializedMergeGenerationCount() : 0,
        externalSorter != null ? externalSorter.getMaterializedMergeEntries() : 0L,
        externalSorter != null ? externalSorter.getMaterializedMergeBytes() : 0L,
        getMaterializedMergeNanos(), finalStreamAndWriteNanos, attachmentNanos);
  }

  static int selectWriterParallelism(final int configured, final int bucketIndexes, final long memoryBudgetBytes,
      final int availableProcessors, final long availableFileDescriptors) {
    if (configured < 1)
      throw new IllegalArgumentException("writer parallelism must be at least 1");
    if (bucketIndexes < 1)
      return 1;

    final long cpuLimit = Math.max(1L, (long) availableProcessors - 1L);
    final long memoryLimit = Math.max(1L, memoryBudgetBytes / WRITER_WORKER_OVERHEAD_BYTES);
    final long descriptorLimit = availableFileDescriptors == Long.MAX_VALUE ? Integer.MAX_VALUE
        : Math.max(1L, availableFileDescriptors / 2L);
    return (int) Math.min(configured,
        Math.min(bucketIndexes, Math.min(cpuLimit, Math.min(memoryLimit, descriptorLimit))));
  }

  private LSMTreeIndexExternalSorter.EntryCursor openSortedEntries() throws IOException {
    if (externalSorter != null)
      return externalSorter.openCursor();

    return new LSMTreeIndexExternalSorter.EntryCursor() {
      private int position;

      @Override
      public boolean hasNext() {
        return position < entries.size();
      }

      @Override
      public Entry next() {
        return entries.get(position++);
      }

      @Override
      public void close() {
        // The in-memory cursor owns no closeable resources.
      }
    };
  }

  private void registerIndex(final LSMTreeIndex index) {
    if (unique == null)
      unique = index.isUnique();
    else if (unique != index.isUnique())
      throw new IndexException("Bucket index '" + index.getName() + "' has incompatible uniqueness for sorted build '"
          + indexName + "'");

    final byte[] indexKeyTypes = index.getBinaryKeyTypes();
    if (binaryKeyTypes == null)
      binaryKeyTypes = Arrays.copyOf(indexKeyTypes, indexKeyTypes.length);
    else if (!Arrays.equals(binaryKeyTypes, indexKeyTypes))
      throw new IndexException("Bucket index '" + index.getName() + "' has incompatible key types for sorted build '"
          + indexName + "'");

    final LSMTreeIndex previous = indexesByBucket.putIfAbsent(index.getAssociatedBucketId(), index);
    if (previous != null && previous != index)
      throw new IndexException("Multiple indexes are associated with bucket " + index.getAssociatedBucketId());
  }

  /**
   * What the entry just added retains, which is what a run is measured by (issue #10267). A fixed estimate per entry, set high enough
   * for the largest key, sized the run at a small fraction of what the budget holds and spilled data that would have stayed in
   * memory. An entry carries its own key unless the run already holds an equal one (a low-cardinality column, #9291), in which case
   * it is only the record and its rid, and the key is paid once when it enters the shared-key table. The size of a key is the one
   * {@link HeapEstimator} gives to its values, sampled (see {@link #keyBytes}).
   */
  private long entryBytes(final TransactionIndexContext.ComparableKey key) {
    if (lastKeyReused)
      return SHARED_ENTRY_BYTES;
    if (lastKeyGroup == Entry.NO_GROUP)
      return ENTRY_BYTES + keyBytes(key);
    sharedTableBytes += SHARED_KEY_TABLE_BYTES;
    return ENTRY_BYTES + keyBytes(key) + SHARED_KEY_TABLE_BYTES;
  }

  /**
   * The heap the values of a key retain: measured for the first keys and for one in {@link #KEY_SAMPLE_INTERVAL} after them, the
   * moving average of those standing in for the others, so the estimate follows a column whose keys change in size without paying
   * for the measure on every entry. It is asked only for the keys an entry carries itself: a key the run already holds costs the
   * entry nothing more, and was measured when it first came in, which is also why dropping the shared-key table does not leave
   * keys uncounted.
   */
  private long keyBytes(final TransactionIndexContext.ComparableKey key) {
    if (sampledKeys < KEY_SAMPLE_FIRST || totalEntries % KEY_SAMPLE_INTERVAL == 0) {
      final long measured = HeapEstimator.estimate(key.values);
      if (sampledKeys == 0)
        averageKeyBytes = measured;
      else {
        final long distance = measured - averageKeyBytes;
        averageKeyBytes += distance / (distance > 0 ? KEY_SAMPLE_RISE_SMOOTHING : KEY_SAMPLE_SMOOTHING);
      }
      sampledKeys++;
      return measured;
    }
    return averageKeyBytes;
  }

  /**
   * Returns the shared holder of the key of the current run that equals this one, so entries with a repeated key (a low-cardinality
   * column) share one object: it saves the memory of the copies, and the run is later ordered by comparing its few distinct keys
   * once instead of every pair of entries (#9291). Once the table is full new keys are no longer retained (their entries carry
   * {@link Entry#NO_GROUP} and the run falls back to comparing keys), which bounds the table for high-cardinality columns where
   * sharing would find nothing.
   */
  private TransactionIndexContext.ComparableKey shareKey(final TransactionIndexContext.ComparableKey key) {
    lastKeyGroup = Entry.NO_GROUP;
    lastKeyReused = false;
    if (!sharingKeys)
      return key;
    if (entries.size() == SHARING_PROBE_ENTRIES && sharedKeyList.size() > SHARING_PROBE_ENTRIES / 2) {
      // keys hardly repeat: stop paying a hash lookup per entry for the rest of the run
      sharingKeys = false;
      allKeysShared = false;
      sharedKeys.clear();
      sharedKeyList.clear();
      runBytes -= sharedTableBytes;
      sharedTableBytes = 0L;
      return key;
    }
    final SharedKey shared = sharedKeys.get(key);
    if (shared != null) {
      lastKeyGroup = shared.id;
      lastKeyReused = true;
      return shared.key;
    }
    if (sharedKeys.size() < MAX_SHARED_KEYS_PER_RUN) {
      lastKeyGroup = sharedKeyList.size();
      sharedKeys.put(key, new SharedKey(key, lastKeyGroup));
      sharedKeyList.add(key);
      return key;
    }
    allKeysShared = false;
    return key;
  }

  /**
   * Orders a run by (key, rid). When every key is shared the distinct keys are sorted once and the entries are ordered by the int
   * rank of their key, which is what makes a low-cardinality build cheap; otherwise it is the plain key comparison.
   */
  private void sortRun(final List<Entry> run) {
    if (!allKeysShared || (sharedKeyList.size() == run.size() && run.size() > 1)) {
      // either some key escaped the table or nothing repeats: ranking buys nothing over comparing the keys
      run.sort(LSMTreeIndexBulkLoader::compareEntries);
      return;
    }
    final int distinct = sharedKeyList.size();
    final Integer[] order = new Integer[distinct];
    for (int i = 0; i < distinct; i++)
      order[i] = i;
    Arrays.sort(order, (x, y) -> sharedKeyList.get(x).compareTo(sharedKeyList.get(y)));
    // keys that compare equal without being equal (a DECIMAL of another scale) are one key to the index: they share a rank, so the
    // entries between them are ordered by rid exactly as compareEntries would
    final int[] rank = new int[distinct];
    int currentRank = 0;
    for (int i = 0; i < distinct; i++) {
      if (i > 0 && sharedKeyList.get(order[i]).compareTo(sharedKeyList.get(order[i - 1])) != 0)
        currentRank++;
      rank[order[i]] = currentRank;
    }
    run.sort((left, right) -> {
      final int byKey = Integer.compare(rank[left.group()], rank[right.group()]);
      return byKey != 0 ? byKey : left.rid().compareTo(right.rid());
    });
  }

  private void resetSharedKeys() {
    sharedKeys.clear();
    sharedKeyList.clear();
    allKeysShared = true;
    sharingKeys = true;
  }

  private void spillCurrentRun() {
    if (entries.isEmpty())
      return;

    try {
      if (externalSorter == null)
        externalSorter = new LSMTreeIndexExternalSorter(database, binaryKeyTypes, indexesByBucket, spillDirectory,
            mergeFanIn, memoryBudgetBytes, spillWorkspace, requestedBuildParallelism);
      sortRun(entries);
      externalSorter.addSortedRun(entries);
      entries.clear();
      runBytes = 0L;
      sharedTableBytes = 0L;
      resetSharedKeys();
    } catch (final IOException error) {
      throw new IndexException("Cannot spill external sort run for index '" + indexName + "'", error);
    }
  }

  private long resolveMemoryBudget(final long configuredMemoryBudgetBytes) {
    final Runtime runtime = Runtime.getRuntime();
    return resolveMemoryBudget(configuredMemoryBudgetBytes, runtime.maxMemory(), runtime.totalMemory(),
        runtime.freeMemory());
  }

  static long resolveMemoryBudget(final long configuredMemoryBudgetBytes, final long maxMemoryBytes,
      final long totalMemoryBytes, final long freeMemoryBytes) {
    if (configuredMemoryBudgetBytes < 0L)
      throw new IllegalArgumentException("memory budget cannot be negative");
    if (configuredMemoryBudgetBytes > 0L) {
      if (configuredMemoryBudgetBytes < MIN_MEMORY_BUDGET_BYTES)
        throw new IllegalArgumentException("memory budget must be at least " + MIN_MEMORY_BUDGET_BYTES + " bytes");
      return configuredMemoryBudgetBytes;
    }

    final long usedHeap = Math.max(0L, totalMemoryBytes - freeMemoryBytes);
    final long effectiveMaxMemory = maxMemoryBytes == Long.MAX_VALUE ? totalMemoryBytes : maxMemoryBytes;
    final long availableHeap = Math.max(0L, effectiveMaxMemory - usedHeap);
    return Math.max(MIN_MEMORY_BUDGET_BYTES, availableHeap / 4L);
  }

  @Override
  public void close() {
    entries.clear();
    if (externalSorter != null)
      try {
        externalSorter.close();
      } catch (final IOException error) {
        throw new IndexException("Cannot remove external sort files for index '" + indexName + "'", error);
      } finally {
        externalSorter = null;
      }
  }

  static int compareEntries(final Entry left, final Entry right) {
    final int keyComparison = left.key() == right.key() ? 0 : left.key().compareTo(right.key());
    return keyComparison != 0 ? keyComparison : left.rid().compareTo(right.rid());
  }

  /** @param group the id of the shared key within the run being collected, {@link #NO_GROUP} when the key is not shared */
  static record Entry(LSMTreeIndex index, TransactionIndexContext.ComparableKey key, RID rid, int group) {
    static final int NO_GROUP = -1;

    Entry(final LSMTreeIndex index, final TransactionIndexContext.ComparableKey key, final RID rid) {
      this(index, key, rid, NO_GROUP);
    }
  }

  private record SharedKey(TransactionIndexContext.ComparableKey key, int id) {
  }

  /**
   * Test seam: caps the entries of a run for the loaders this thread creates next, so that a test can make a small table spill
   * without a budget the size of the data. The budget alone no longer does it: a run is sized by what its entries retain, and a
   * handful of thousands retain far less than the smallest budget (issue #10267). Zero removes the cap.
   */
  public static void setEntriesPerRunTestLimit(final int limit) {
    if (limit <= 0)
      ENTRIES_PER_RUN_TEST_LIMIT.remove();
    else
      ENTRIES_PER_RUN_TEST_LIMIT.set(limit);
  }

  static void setBuildTestHook(final BuildTestHook hook) {
    if (hook == null)
      BUILD_TEST_HOOK.remove();
    else
      BUILD_TEST_HOOK.set(hook);
  }

  private void invokeBuildTestHook(final BuildPhase phase, final LSMTreeIndex index,
      final int completedBuckets) {
    if (buildTestHook != null)
      buildTestHook.onPhase(phase, index, completedBuckets);
  }

  enum BuildPhase {
    AFTER_SORT,
    AFTER_BUCKET_APPEND,
    AFTER_ENTRY_WRITES,
    AFTER_BUCKET_ATTACHMENT,
    AFTER_ALL_ATTACHMENTS
  }

  @FunctionalInterface
  interface BuildTestHook {
    void onPhase(BuildPhase phase, LSMTreeIndex index, int completedBuckets);
  }

  public record BuildOutcome(long entries, int bucketIndexes, int finalRuns, long spillBytes, long writeMillis,
                             long memoryBudgetBytes) {
  }

  public record StageMetrics(int requestedMergeFanIn, int admittedMergeFanIn,
                             int requestedBuildParallelism, int admittedMergeParallelism,
                             int maxConcurrentMerges, int admittedWriterParallelism,
                             int maxConcurrentWriters, int initialRuns, int finalRuns,
                             long initialRunEntries, long initialRunBytes, long initialRunNanos,
                             long inMemorySortNanos, int materializedMergeGenerations,
                             long materializedMergeEntries, long materializedMergeBytes,
                             long materializedMergeNanos, long finalStreamAndWriteNanos, long attachmentNanos) {
  }

  @FunctionalInterface
  private interface SortedGroupConsumer {
    void accept(Entry first, RID[] rids) throws Exception;
  }

  private final class BucketWriteDispatcher implements AutoCloseable {
    private final Map<LSMTreeIndex, BucketWriter> writers;
    private final List<ArrayBlockingQueue<WriteBatch>> queues;
    private final List<WriteBatch> pendingBatches;
    private final Map<Integer, Integer> workerByBucket = new LinkedHashMap<>();
    private final ExecutorService executor;
    private final List<Future<?>> futures = new ArrayList<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicInteger activeWriters = new AtomicInteger();
    private final AtomicInteger maxActiveWriters = new AtomicInteger();
    private final WriteBatch poison = new WriteBatch(true);
    private boolean completed;

    private BucketWriteDispatcher(final Map<LSMTreeIndex, BucketWriter> writers, final int workerCount) {
      this.writers = writers;
      this.queues = new ArrayList<>(workerCount);
      this.pendingBatches = new ArrayList<>(workerCount);

      final List<Integer> bucketIds = new ArrayList<>(indexesByBucket.keySet());
      bucketIds.sort(Integer::compareTo);
      for (int i = 0; i < bucketIds.size(); i++)
        workerByBucket.put(bucketIds.get(i), i % workerCount);

      final AtomicInteger threadNumber = new AtomicInteger();
      executor = Executors.newFixedThreadPool(workerCount, task -> {
        final Thread thread = new Thread(task, "arcadedb-index-bucket-writer-" + threadNumber.incrementAndGet());
        thread.setDaemon(true);
        return thread;
      });
      try {
        for (int i = 0; i < workerCount; i++) {
          final ArrayBlockingQueue<WriteBatch> queue = new ArrayBlockingQueue<>(WRITER_QUEUE_CAPACITY);
          queues.add(queue);
          pendingBatches.add(new WriteBatch(false));
          futures.add(executor.submit(() -> runWorker(queue)));
        }
      } catch (final RuntimeException | Error error) {
        executor.shutdownNow();
        throw error;
      }
    }

    private void append(final Entry first, final RID[] rids) throws Exception {
      checkFailure();
      final BucketWriter writer = getOrCreateWriter(writers, first.index());
      final Integer worker = workerByBucket.get(first.index().getAssociatedBucketId());
      if (worker == null)
        throw new IndexException("No writer worker assigned to bucket " + first.index().getAssociatedBucketId());

      WriteBatch batch = pendingBatches.get(worker);
      batch.add(writer, first.key().values, rids);
      if (batch.isFull()) {
        enqueue(queues.get(worker), batch);
        pendingBatches.set(worker, new WriteBatch(false));
      }
    }

    private void complete() throws Exception {
      for (int i = 0; i < queues.size(); i++) {
        final WriteBatch pending = pendingBatches.get(i);
        if (!pending.isEmpty())
          enqueue(queues.get(i), pending);
        enqueue(queues.get(i), poison);
      }

      executor.shutdown();
      for (final Future<?> future : futures) {
        try {
          future.get();
        } catch (final ExecutionException error) {
          final Throwable cause = error.getCause();
          if (cause == null)
            throw new IndexException("Sorted index bucket writer failed without a cause", error);
          failure.compareAndSet(null, cause);
          checkFailure();
        } catch (final InterruptedException error) {
          Thread.currentThread().interrupt();
          checkFailure();
          throw error;
        }
      }
      checkFailure();
      if (!executor.awaitTermination(30L, TimeUnit.SECONDS))
        throw new IndexException("Timed out waiting for sorted index bucket writers");
      completed = true;
    }

    private void runWorker(final ArrayBlockingQueue<WriteBatch> queue) {
      try {
        while (true) {
          if (failure.get() != null)
            return;
          final WriteBatch batch = queue.take();
          if (batch.isPoison())
            return;

          final int active = activeWriters.incrementAndGet();
          maxActiveWriters.accumulateAndGet(active, Math::max);
          try {
            for (int i = 0; i < batch.size; i++) {
              if (failure.get() != null)
                return;
              final BucketWriter writer = batch.writer(i);
              writer.append(batch.keys(i), batch.rids(i));
              invokeBuildTestHook(BuildPhase.AFTER_BUCKET_APPEND, writer.mainIndex,
                  completedWriterGroups.incrementAndGet());
            }
          } finally {
            activeWriters.decrementAndGet();
          }
        }
      } catch (final InterruptedException error) {
        failure.compareAndSet(null, error);
        Thread.currentThread().interrupt();
      } catch (final Throwable error) {
        failure.compareAndSet(null, error);
      }
    }

    private void enqueue(final ArrayBlockingQueue<WriteBatch> queue, final WriteBatch batch) throws Exception {
      while (!queue.offer(batch, 100L, TimeUnit.MILLISECONDS))
        checkFailure();
    }

    private void checkFailure() throws Exception {
      final Throwable error = failure.get();
      if (error == null)
        return;
      if (error instanceof Exception exception)
        throw exception;
      if (error instanceof Error fatal)
        throw fatal;
      throw new IndexException("Sorted index bucket writer failed", error);
    }

    private int getMaxConcurrentWriters() {
      return maxActiveWriters.get();
    }

    @Override
    public void close() {
      if (!completed) {
        for (final ArrayBlockingQueue<WriteBatch> queue : queues)
          queue.clear();
        executor.shutdownNow();
      }
      try {
        if (!executor.awaitTermination(30L, TimeUnit.SECONDS))
          LogManager.instance().log(LSMTreeIndexBulkLoader.this, Level.WARNING,
              "Timed out stopping sorted index bucket writers for '%s'", indexName);
      } catch (final InterruptedException error) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private final class WriteBatch {
    private final BucketWriter[] writers;
    private final Object[][] keys;
    private final RID[][] rids;
    private final boolean poison;
    private int size;

    private WriteBatch(final boolean poison) {
      this.poison = poison;
      this.writers = poison ? null : new BucketWriter[WRITER_BATCH_GROUPS];
      this.keys = poison ? null : new Object[WRITER_BATCH_GROUPS][];
      this.rids = poison ? null : new RID[WRITER_BATCH_GROUPS][];
    }

    private void add(final BucketWriter writer, final Object[] key, final RID[] ridValues) {
      writers[size] = writer;
      keys[size] = key;
      rids[size] = ridValues;
      size++;
    }

    private BucketWriter writer(final int index) {
      return writers[index];
    }

    private Object[] keys(final int index) {
      return keys[index];
    }

    private RID[] rids(final int index) {
      return rids[index];
    }

    private boolean isEmpty() {
      return size == 0;
    }

    private boolean isFull() {
      return size == WRITER_BATCH_GROUPS;
    }

    private boolean isPoison() {
      return poison;
    }
  }

  private final class BucketWriter {
    private final LSMTreeIndex                       mainIndex;
    private final LSMTreeIndexCompacted              compactedIndex;
    private final LSMTreeIndexCompactedStreamWriter  streamWriter;
    private       boolean                            attached;

    private BucketWriter(final LSMTreeIndex mainIndex) throws IOException {
      this.mainIndex = mainIndex;
      this.compactedIndex = mainIndex.getMutableIndex().createNewForCompaction();
      try {
        database.getSchema().getEmbedded().registerFile(compactedIndex);
        this.streamWriter = new LSMTreeIndexCompactedStreamWriter(mainIndex, compactedIndex);
      } catch (final RuntimeException error) {
        try {
          database.getFileManager().dropFile(compactedIndex.getFileId());
        } catch (final Throwable cleanupError) {
          error.addSuppressed(cleanupError);
        }
        throw error;
      }
    }

    private void append(final Object[] keys, final RID[] rids) throws IOException, InterruptedException {
      streamWriter.appendBounded(keys, rids,
          LSMTreeIndexCompactedStreamWriter.DEFAULT_MAX_DATA_PAGES_PER_SERIES);
    }

    private void finishAndAttach() throws IOException, InterruptedException {
      streamWriter.finishIfActive();
      database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database);
      // Issue #14462: written without the WAL, and the swap below (and on a live index the drop of the files it replaces)
      // makes this file the only copy of the entries: it is forced first, and a page not on the disk fails the load before it
      mainIndex.makeCompactedFileDurable(compactedIndex, 0);
      if (!replacingLiveIndexes) {
        mainIndex.splitIndex(mainIndex.getMutableIndex().getTotalPages(), compactedIndex, false);
        compactedIndex.setEntryCount(streamWriter.getWrittenEntries());
        attached = true;
        return;
      }

      // A LIVE INDEX: published as a full compaction publishes its result. Nothing of the previous mutable file is carried
      // over (the caller holds its commit lock, so the scan saw everything it holds), the schema is saved by the swap so a
      // crash after it reopens on the new files, and the previous compacted file is retired once no cursor reads it.
      final LSMTreeIndexCompacted previousCompacted = mainIndex.getMutableIndex().getSubIndex();
      mainIndex.splitIndex(mainIndex.getMutableIndex().getTotalPages(), compactedIndex, true);
      compactedIndex.setEntryCount(streamWriter.getWrittenEntries());
      attached = true;
      mainIndex.resetDeadEntriesSkippedSinceFullCompaction();
      if (previousCompacted != null && previousCompacted != compactedIndex) {
        database.getSchema().getEmbedded().setMigratedFileId(previousCompacted.getFileId(),
            compactedIndex.getFileId(), false);
        // As a full compaction does (issue #14462): a swap whose schema could not be saved keeps the previous file, which the
        // schema on disk still reaches through the previous mutable file, and an HA leader keeps it until the swap is published
        database.getWrappedDatabaseInstance().runOnceCompactionIsPublished(previousCompacted.getFileId(), () -> {
          if (!mainIndex.isSwapNotPersisted())
            mainIndex.retireCompactedIndex(previousCompacted);
        });
      }
    }

    private void abort() {
      // A swap that failed past its publication (issue #12348) left the index naming this file: dropping it would leave the
      // index naming a file that is gone
      if (attached || mainIndex.getMutableIndex().getSubIndex() == compactedIndex)
        return;
      try {
        database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database);
        // the filter file describes the file that goes: dropped with it, as a failed compaction does (issue #14462)
        final LSMTreeIndexBloomFilter bloomFilter = compactedIndex.getBloomFilter();
        if (bloomFilter != null)
          bloomFilter.dropQuietly();
        database.transaction(() -> {
          try {
            database.getPageManager().deleteFile(database, compactedIndex.getFileId());
            database.getFileManager().dropFile(compactedIndex.getFileId());
            database.getSchema().getEmbedded().removeFile(compactedIndex.getFileId());
          } catch (final IOException error) {
            throw new IndexException("Cannot remove failed sorted index file '" + compactedIndex.getName() + "'", error);
          }
        }, false, 1, null, null);
      } catch (final Throwable error) {
        LogManager.instance().log(this, Level.WARNING, "Cannot clean failed sorted index file '%s'", error,
            compactedIndex.getName());
      }
    }
  }
}
