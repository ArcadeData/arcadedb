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
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.ComponentFactory;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.EmptyIndexCursor;
import com.arcadedb.index.IndexBuildRefusedException;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexFactoryHandler;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IndexReplacedException;
import com.arcadedb.index.IntegralKeyBound;
import com.arcadedb.index.IntegralKeyBound.RangeBound;
import com.arcadedb.index.PendingIndexRemovals;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.SubMillisKeys;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.IndexBuilder;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.LockManager;
import com.arcadedb.utility.RWLockContext;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * LSM-Tree index implementation. It relies on a mutable index and its underlying immutable, compacted index.
 */
public class LSMTreeIndex implements RangeIndex, IndexInternal {
  private static final IndexCursor                   EMPTY_CURSOR = new EmptyIndexCursor();
  // Not final for ONE writer only, restoreLogicalName(), which runs while a schema load builds this instance and before
  // the load publishes it. The name is otherwise fixed for life: a compaction swaps the mutable FILE (and its name) in
  // and out underneath it, which is why getMostRecentFileName() and getName() can differ (issue #9213).
  private              String                        name;
  private final        RWLockContext                 lock         = new RWLockContext();
  // Test seam: runs in splitIndex() once the swap is published and saved, before the previous mutable file is dropped
  private static final ThreadLocal<Runnable>         AFTER_SWAP_TEST_HOOK = new ThreadLocal<>();
  // Test seam (issue #14462): answers true for a file a compaction publishes whose force must fail, as an fsync the disk refused
  private static final ThreadLocal<Predicate<PaginatedComponent>> FORCE_FAILURE_TEST_HOOK = new ThreadLocal<>();
  protected final      AtomicReference<INDEX_STATUS> status       = new AtomicReference<>(INDEX_STATUS.AVAILABLE);
  /** Whether the compaction in progress gave up at its swap, see {@link #setSwapRefused()}. Its thread only. */
  private              boolean                       swapRefused;
  /**
   * Set on a bucket index {@code REBUILD INDEX} created for a bucket its type index lacked, from its creation until it is filled,
   * and persisted in its schema entry: a type index does not count it as present meanwhile, and a schema load that finds the flag
   * (a process that stopped before the fill) leaves the bucket index out, so the type index reopens incomplete and reported as not
   * valid rather than complete and empty for that bucket.
   */
  private volatile     boolean                       awaitingFill;
  /**
   * Whether this index may hold entries an older build wrote under the old spelling of a key, which a seek, a removal and the
   * uniqueness check then read too (issues #12160 and #12233, {@link LSMTreeIndexLegacyKeys}). Off for an index this build creates,
   * whose schema entry carries {@link #CANONICAL_KEYS}; on for one a schema load finds without it, which an older build wrote; off
   * again once {@code REBUILD INDEX} has written every entry under its canonical key.
   */
  private volatile     boolean                       mayHoldLegacyKeys;
  /** Whether the DATETIME_MICROS and DATETIME_NANOS keys keep every digit of the record (issue #16039). */
  private final        SubMillisKeys                 subMillisKeys = new SubMillisKeys();
  /**
   * The schema entry key of an LSM_TREE index whose entries are all under their canonical key, see {@link #mayHoldLegacyKeys}. A HASH
   * index carries it for the same reason (issue #14794).
   */
  public static final  String                        CANONICAL_KEYS = "canonicalKeys";
  /**
   * The schema entry key that tells {@link #CANONICAL_KEYS} holds for a STRING key over a property declared with another type too
   * (issue #15553). Written only for an index that has such a key: a build before that issue wrote {@link #CANONICAL_KEYS} for it as
   * well, and yet keyed 2.0 as "2.0" while the property was declared. Without it such an index may hold old spellings.
   */
  public static final  String                        CANONICAL_DECLARED_KEYS = "canonicalDeclaredKeys";
  /**
   * Compacted files replaced by a FULL compaction, awaiting their physical drop. The swap (under the write
   * lock) guarantees no NEW cursor can reach them, but live series cursors load pages lazily and may still
   * read them: each file is dropped only once its active-cursor count drains to zero (checked at every
   * subsequent compaction round and at close/drop time).
   */
  private final        List<LSMTreeIndexCompacted>   retiredCompactedIndexes = new CopyOnWriteArrayList<>();
  // old mutable files a published compaction could not drop at once, because a commit still held their lock (#11240)
  private final        List<LSMTreeIndexMutable>     retiredMutables         = new CopyOnWriteArrayList<>();
  // Set when the schema save of the last swap failed (issue #11240): the schema on disk still names the files the swap
  // replaced, so they are kept. Read only by what the same compaction runs after the save; compactions of one index are
  // serial
  private volatile     boolean                       swapNotPersisted;
  /** Cumulative dead (tombstone-resolved) keys skipped by scans since this index was loaded. */
  private final        AtomicLong                    statsDeadEntriesSkipped = new AtomicLong();
  /**
   * The same keys counted since the last FULL compaction (or the load): the price the scans have paid so far for the
   * dead entries only a full compaction can drop, which is what starts one early (#10919, see
   * {@link com.arcadedb.GlobalConfiguration#INDEX_COMPACTION_FULL_DEAD_ENTRIES_RATIO}).
   */
  private final        AtomicLong                    deadEntriesSkippedSinceFullCompaction = new AtomicLong();
  private              TypeIndex                     typeIndex;
  private              boolean                       valid        = true;
  private              IndexMetadata                 metadata;
  // #4960: volatile because the reference is swapped under the write lock (splitIndex) but read
  // WITHOUT the lock by getFileId/getKeyTypes/getBinaryKeyTypes/convertKeys and the metadata paths:
  // an unfenced reader could otherwise see a stale (or partially constructed) instance.
  protected volatile   LSMTreeIndexMutable           mutable;

  public static class LSMTreeIndexFactoryHandler implements IndexFactoryHandler {
    @Override
    public IndexInternal create(final IndexBuilder<?> builder) {
      checkSupportedKeyTypes(builder.getIndexName(), builder.getKeyTypes());
      return new LSMTreeIndex(builder.getDatabase(), builder.getIndexName(), builder.isUnique(), builder.getFilePath(),
          ComponentFile.MODE.READ_WRITE, builder.getKeyTypes(), builder.getLsmTreePageSize(), builder.getNullStrategy());
    }
  }

  /**
   * Refuses the key types an LSM_TREE index cannot order (issue #12753). An embedded document has no order, so
   * {@code BinaryComparator} cannot compare two of them: the index was accepted, the first insert written and the second
   * one failed with a {@code ClassCastException}. EMBEDDED is the only such type a declared property can hand the builder:
   * LIST and MAP keys are compared element by element, and a {@code BY ITEM} index over a LIST of embedded documents is
   * keyed by STRING ({@code TypeIndexBuilder.listItemKeyType}).
   * <p>
   * Called by the factory handler, before any file is created, as {@code HashIndexBucket.checkSupportedKeyTypes} is for HASH.
   * The load path deliberately does not call it: an index already on disk keeps opening, so it can still be dropped. Every
   * NEW sub-index of such an index (a bucket added to its type, a rebuild) is refused by the same check.
   * <p>
   * The refusal is an {@link IndexBuildRefusedException}, an {@link IndexException}: the definition is the caller's to correct
   * (HTTP 400), not a server fault (issue #15439).
   */
  static void checkSupportedKeyTypes(final String indexName, final Type[] keyTypes) {
    if (keyTypes == null)
      return;
    for (final Type keyType : keyTypes)
      if (keyType == Type.EMBEDDED)
        throw new IndexBuildRefusedException(
            "Cannot create index '" + indexName + "' of type LSM_TREE because the key type " + keyType.name()
                + " cannot be used as an LSM_TREE index key: an embedded document has no order. Index a field of it (a nested path"
                + " such as 'p.x') instead");
  }

  /**
   * Loads the mutable component of an index from its file, or answers null - leaving the file out of the schema, untouched
   * - when the file has no header to load (issue #10046). Such a file is a compaction's new mutable whose pages have not
   * arrived: an HA follower holds one between the entry that creates a compaction's files and the entry that writes them,
   * and keeps it when that sequence is cut short. Loaded anyway, it came back with no key types, and once bound to its
   * index it failed every lookup and range scan with an {@code ArrayIndexOutOfBoundsException}. Left out, the index it
   * would have stood for is reported missing by the schema, which keeps answering through a scan, and a
   * {@code REBUILD INDEX} restores it. Never dropped from here: a load must not delete what it cannot read (#4743).
   * <p>
   * A compacted file needs no such guard: it never reads its own header - the mutable that points at it hands it its key
   * types - and only a mutable whose header names it ever attaches it. A compacted file left behind by the same cut-short
   * sequence is therefore claimed by no mutable, and the load's orphan sweep reclaims it.
   */
  private static PaginatedComponent loadMutable(final DatabaseInternal database, final String name, final boolean unique,
      final String filePath, final int id, final ComponentFile.MODE mode, final int pageSize, final int version)
      throws IOException {
    try {
      return new LSMTreeIndex(database, name, unique, filePath, id, mode, pageSize, version).mutable;
    } catch (final LSMTreeIndexMutable.MissingHeaderException e) {
      LogManager.instance().log(LSMTreeIndex.class, Level.SEVERE,
          "Index file '%s' (fileId=%d) is not loaded: %s. It is the trace of an index compaction that did not complete; "
              + "if an index needs it, run 'REBUILD INDEX' on that index or 'CHECK DATABASE FIX'", null, filePath, id, e.getMessage());
      return null;
    }
  }

  public static class PaginatedComponentFactoryHandlerUnique implements ComponentFactory.PaginatedComponentFactoryHandler {
    @Override
    public PaginatedComponent createOnLoad(final DatabaseInternal database, final String name, final String filePath,
                                           final int id,
                                           final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
      if (filePath.endsWith(LSMTreeIndexCompacted.UNIQUE_INDEX_EXT))
        return new LSMTreeIndexCompacted(null, database, name, true, filePath, id, mode, pageSize, version);

      return loadMutable(database, name, true, filePath, id, mode, pageSize, version);
    }
  }

  public static class PaginatedComponentFactoryHandlerNotUnique implements ComponentFactory.PaginatedComponentFactoryHandler {
    @Override
    public PaginatedComponent createOnLoad(final DatabaseInternal database, final String name, final String filePath,
                                           final int id,
                                           final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
      if (filePath.endsWith(LSMTreeIndexCompacted.UNIQUE_INDEX_EXT))
        return new LSMTreeIndexCompacted(null, database, name, false, filePath, id, mode, pageSize, version);

      return loadMutable(database, name, false, filePath, id, mode, pageSize, version);
    }
  }

  /**
   * Called at creation time.
   */
  public LSMTreeIndex(final DatabaseInternal database, final String name, final boolean unique, final String filePath,
                      final ComponentFile.MODE mode, final Type[] keyTypes, final int pageSize,
                      final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    try {
      this.name = name;
      this.metadata = new IndexMetadata(null, null, -1);
      this.mutable = new LSMTreeIndexMutable(this, database, name, unique, filePath, mode, keyTypes, pageSize,
          nullStrategy);
    } catch (final IOException e) {
      throw new IndexException("Error on creating index '" + name + "'", e);
    }
  }

  /**
   * Called at load time (1st page only).
   */
  public LSMTreeIndex(final DatabaseInternal database, final String name, final boolean unique, final String filePath
      , final int id,
                      final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
    // The name passed here is the component name parsed from the on-disk file, which is ALREADY in its
    // encoded form (e.g. a composite type "Foo~Water" lands on disk as "Foo%7EWater"). Re-encoding it here
    // would double-encode it (e.g. "%7E" -> "%257E"), so the wrapper name no longer matches the persisted
    // schema entry, breaking inherited-index lookups on multi-label/inherited types after a restart (#4454).
    this.name = name;
    this.metadata = new IndexMetadata(null, null, -1);
    this.mutable = new LSMTreeIndexMutable(this, database, name, unique, filePath, id, mode, pageSize, version);
  }

  /**
   * Gives an instance a schema load has just built from its file back the logical name the index answered to when the
   * schema was saved (issue #9213). The load path names an LSM index after the file it reads, and a compaction swaps a
   * file named {@code <prefix>_<nanoTime>} in while the live index keeps its name, so after a restart - or on an HA
   * follower, which re-reads the schema for a compaction entry - the same index used to come back under the new file
   * name. {@code TypeIndex.equals} compares bucket indexes by name, so the leader's and a follower's copy of one type
   * never matched again, and every lookup by the old name stopped resolving after a restart.
   * <p>
   * Only {@code LocalSchema} calls this, for an instance it has not published yet: no transaction can have queued
   * entries under the old name, and nothing has hashed it, so the change of {@link #hashCode()} is unobservable.
   */
  public void restoreLogicalName(final String logicalName) {
    // Only an instance still named after its file, i.e. one a load has just built: renaming a live index would hide the
    // entries transactions queued under its current name (see LSMTreeIndexCursor, #8817).
    if (!name.equals(mutable.getName()))
      throw new IllegalStateException(
          "Cannot restore the name '" + logicalName + "' on index '" + name + "': it no longer answers to its file name");
    this.name = logicalName;
  }

  /**
   * Registers a compacted file replaced by a full compaction and immediately attempts the physical drop
   * (it succeeds right away when no scan holds a series cursor over it).
   */
  void retireCompactedIndex(final LSMTreeIndexCompacted retired) {
    retiredCompactedIndexes.add(retired);
    dropRetiredCompactedIndexes();
  }

  /**
   * Physically drops every retired compacted file whose active-cursor count drained to zero. The count can
   * only decrease: the swap that retired the file happened under the write lock, so all cursor construction
   * since then targets the replacement file. Each drop also takes the file's transaction lock (same protocol
   * as splitIndex for the old mutable file), so a transaction mid-commit that locked the old file id never
   * has it dropped underneath it; transactions that resolved the old id but have not locked yet converge via
   * the migrated-file mapping. Synchronized so concurrent callers (a compaction round and a close) cannot
   * double-drop the same file.
   */
  /** Whether the schema save of the last swap failed, so the files it replaced must stay (issue #11240). */
  boolean isSwapNotPersisted() {
    return swapNotPersisted;
  }

  /**
   * Makes the pages a compaction wrote to a compacted file, and to its bloom filters, durable before a swap publishes it
   * (issue #14462). They are written WITHOUT the WAL and were never forced, and the swap saves the schema that names the file
   * and then drops the files it replaces: a power loss or an OS crash after that lost those index entries for good, with
   * nothing left to replay and the source pages gone. Waits for any page of the series still queued for the flush (up to
   * {@link GlobalConfiguration#FLUSH_ALL_PAGES_TIMEOUT}; a full data page is queued when the next one starts, and a finished
   * series is rewritten synchronously, so normally there is none) and forces the file and its bloom filter, so the swap only
   * has the few pages it writes itself left to force.
   * <p>
   * Only the pages from {@code firstWrittenPage} on are looked up in the flush queue: the pages before them were made durable
   * by the round that wrote them, so a round costs what it wrote, not the size of the file. The bloom filter is only forced:
   * every page of it is written synchronously, none is ever queued.
   *
   * @param firstWrittenPage the first page of the compacted file this compaction wrote, 0 for a file it created
   *
   * @throws TimeoutException when a page is not on the disk at the deadline (a flush suspended by a backup, or lagging
   *                          behind) or a file could not be forced: the compaction must not be published, and is retried later
   */
  void makeCompactedFileDurable(final LSMTreeIndexCompacted compactedIndex, final int firstWrittenPage) {
    final DatabaseInternal database = getDatabase();
    final long timeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    // 0 is "wait forever" for this setting
    final long maxWaitMillis = timeout > 0 ? timeout : Long.MAX_VALUE / 2;
    final int[] notOnDisk = database.getPageManager()
        .flushAndSyncWithoutWAL(database, compactedIndex.getFileId(), firstWrittenPage, compactedIndex.getTotalPages(),
            maxWaitMillis);
    if (notOnDisk.length > 0)
      throw new TimeoutException(
          "Cannot publish the compaction of index '" + name + "': " + notOnDisk.length + " pages of file '" + compactedIndex.getName()
              + "' are not on the disk yet");
    // forced already by the call above unless the fsync failed, which this retries and reports
    if (!forceFile(database, compactedIndex))
      throw notForced(compactedIndex);

    final LSMTreeIndexBloomFilter bloomFilter = compactedIndex.getBloomFilter();
    if (bloomFilter != null && !forceFile(database, bloomFilter))
      // a filter page lost under a directory page that survived answers "absent" for a key the series holds
      throw notForced(bloomFilter);
  }

  private TimeoutException notForced(final PaginatedComponent component) {
    return new TimeoutException(
        "Cannot publish the compaction of index '" + name + "': file '" + component.getName() + "' could not be forced to the disk");
  }

  /**
   * Forces one file a compaction publishes, with its directory entry when it was created or renamed (issue #14462).
   *
   * @return false when the fsync failed: the file is not durable and the compaction must not be published
   */
  private static boolean forceFile(final DatabaseInternal database, final PaginatedComponent component) {
    final Predicate<PaginatedComponent> failing = FORCE_FAILURE_TEST_HOOK.get();
    if (failing != null && failing.test(component))
      return false;
    return database.getFileManager().syncFile(component.getFileId());
  }

  synchronized void dropRetiredCompactedIndexes() {
    for (final LSMTreeIndexCompacted retired : retiredCompactedIndexes) {
      if (retired.countActiveCursors() != 0)
        continue;

      final int fileId = retired.getFileId();
      final LockManager.LOCK_STATUS locked = getDatabase().getTransactionManager().tryLockFile(fileId, 0,
          Thread.currentThread());
      if (locked == LockManager.LOCK_STATUS.NO)
        // a committing transaction still holds the file lock: retry at the next round
        continue;

      try {
        retired.drop();
        retiredCompactedIndexes.remove(retired);
      } catch (final IOException e) {
        LogManager.instance()
            .log(this, Level.WARNING, "Error on dropping retired compacted index file '%s'", e, retired.getName());
      } finally {
        if (locked == LockManager.LOCK_STATUS.YES)
          getDatabase().getTransactionManager().unlockFile(fileId, Thread.currentThread());
      }
    }

    for (final LSMTreeIndexMutable retired : retiredMutables) {
      final int fileId = retired.getFileId();
      final LockManager.LOCK_STATUS locked = getDatabase().getTransactionManager().tryLockFile(fileId, 0,
          Thread.currentThread());
      if (locked == LockManager.LOCK_STATUS.NO)
        continue;

      try {
        retired.drop();
        retiredMutables.remove(retired);
      } catch (final IOException e) {
        LogManager.instance()
            .log(this, Level.WARNING, "Error on deleting old copy of mutable index file %s", e, retired.getName());
      } finally {
        if (locked == LockManager.LOCK_STATUS.YES)
          getDatabase().getTransactionManager().unlockFile(fileId, Thread.currentThread());
      }
    }
  }

  public boolean scheduleCompaction() {
    checkIsValid();
    if (getDatabase().getPageManager().isPageFlushingSuspended(getDatabase()))
      return false;
    return status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.COMPACTION_SCHEDULED);
  }

  @Override
  public IndexMetadata getMetadata() {
    return metadata;
  }

  @Override
  public void setMetadata(final IndexMetadata metadata) {
    checkIsValid();
    this.metadata = metadata;
    updateCaseInsensitiveKeys();
  }

  @Override
  public void setMetadata(final JSONObject indexJSON) {
    final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy =
        LSMTreeIndexAbstract.NULL_STRATEGY.valueOf(
            indexJSON.getString("nullStrategy", LSMTreeIndexAbstract.NULL_STRATEGY.ERROR.name())
        );

    setNullStrategy(nullStrategy);

    if (indexJSON.has("typeName"))
      this.metadata.typeName = indexJSON.getString("typeName");
    if (indexJSON.has("properties")) {
      final var jsonArray = indexJSON.getJSONArray("properties");
      this.metadata.propertyNames = new ArrayList<>();
      for (int i = 0; i < jsonArray.length(); i++)
        metadata.propertyNames.add(jsonArray.getString(i));
    }
    final JSONArray collationsJSON = indexJSON.getJSONArray("collations", null);
    if (collationsJSON != null)
      metadata.collations = collationsJSON.toListOfStrings();

    // #12160, #12233: the entry of a plain LSM_TREE index an older build wrote has no marker, and its entries may still spell a key
    // as that build did. The kinds stored in an LSM tree of their own (full-text, geospatial...) key it by tokens, which no build
    // spelled another way
    mayHoldLegacyKeys = Schema.INDEX_TYPE.LSM_TREE.name().equals(indexJSON.getString("type", Schema.INDEX_TYPE.LSM_TREE.name()))
        && !indexJSON.getBoolean(CANONICAL_KEYS, false);
    subMillisKeys.load(indexJSON);
    updateCaseInsensitiveKeys();
  }

  /**
   * Called by a schema load after {@link #setMetadata(JSONObject)}, with the type of the index: its entries may be under an old spelling
   * in spite of {@link #CANONICAL_KEYS} when a build before #15553 wrote them, see {@link #CANONICAL_DECLARED_KEYS}.
   */
  public void checkKeysOfDeclaredProperties(final DocumentType type, final JSONObject indexJSON) {
    if (!mayHoldLegacyKeys && !indexJSON.getBoolean(CANONICAL_DECLARED_KEYS, false)
        && Schema.INDEX_TYPE.LSM_TREE.name().equals(indexJSON.getString("type", Schema.INDEX_TYPE.LSM_TREE.name()))
        && LSMTreeIndexAbstract.hasTextKeyOfTypedProperty(type, metadata.propertyNames, mutable.binaryKeyTypes))
      mayHoldLegacyKeys = true;
  }

  @Override
  public void updateTypeName(final String newTypeName) {
    final String oldTypeName = metadata.typeName;
    if (mutable != null) {
      try {
        // Rename through the component so the component name and the FileManager map follow the file. A null result
        // means the index sits on a bucket attached with addBucket(), whose name does not follow the type name.
        final String newComponentName = LocalSchema.rebaseComponentName(mutable.getName(), oldTypeName, newTypeName,
            getDatabase().getSchema().getEncoding());
        if (newComponentName != null)
          mutable.rename(newComponentName);
      } catch (IOException e) {
        throw new SchemaException("Error on renaming index file for index '" + name + "'", e);
      }
    }
    // Only once the file actually moved: on failure the caller reverts the type to its old name, and metadata
    // already pointing at the new one would leave the index disagreeing with both the type and the file.
    metadata.typeName = newTypeName;
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    return mutable.binaryKeyTypes;
  }

  @Override
  public List<Integer> getFileIds() {
    return lock.executeInReadLock(() -> {
      final List<Integer> ids = new ArrayList<>(2);
      ids.add(getFileId());
      if (mutable.getSubIndex() != null)
        ids.add(mutable.getSubIndex().getFileId());
      return ids;
    });
  }

  @Override
  public TypeIndex getTypeIndex() {
    return typeIndex;
  }

  @Override
  public void setTypeIndex(final TypeIndex typeIndex) {
    this.typeIndex = typeIndex;
  }

  @Override
  public Type[] getKeyTypes() {
    return mutable.keyTypes;
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, metadata.associatedBucketId, metadata.typeName, metadata.propertyNames);
  }

  @Override
  public boolean equals(final Object obj) {
    if (obj == this)
      return true;

    if (!(obj instanceof LSMTreeIndex))
      return false;

    final LSMTreeIndex m2 = (LSMTreeIndex) obj;

    if (!BinaryComparator.equalsString(name, m2.name))
      return false;

    if (!BinaryComparator.equalsString(metadata.typeName, m2.metadata.typeName))
      return false;

    if (metadata.associatedBucketId != m2.metadata.associatedBucketId)
      return false;

    return metadata.propertyNames.equals(m2.metadata.propertyNames);
  }

  @Override
  public Schema.INDEX_TYPE getType() {
    return Schema.INDEX_TYPE.LSM_TREE;
  }

  @Override
  public String getTypeName() {
    return metadata.typeName;
  }

  @Override
  public List<String> getPropertyNames() {
    return metadata.propertyNames;
  }

  @Override
  public boolean compact() throws IOException, InterruptedException {
    // Every exit before the status moves to COMPACTION_IN_PROGRESS hands the reservation scheduleCompaction() took back, as
    // LSMVectorIndex.compact() does: left COMPACTION_SCHEDULED, the index would never compact again (scheduleCompaction() only
    // moves AVAILABLE) and refuse every DROP INDEX until the database is reopened (issue #14504). A finally rather than a catch,
    // so an Error or any later early return cannot skip the release either. Cleared as soon as this attempt settles its own
    // reservation, so the finally never takes back one that another thread made meanwhile
    boolean reservationHeld = true;
    try {
      checkIsValid();
      final DatabaseInternal database = getDatabase();

      if (database.getMode() == ComponentFile.MODE.READ_ONLY)
        throw new DatabaseIsReadOnlyException("Cannot update the index '" + getName() + "'");

      if (database.getPageManager().isPageFlushingSuspended(database)) {
        // POSTPONE COMPACTING (DATABASE BACKUP IN PROGRESS?). The reservation is given back before the index is queued, or the worker
        // that takes it from the queue could not schedule it again (issue #15871)
        reservationHeld = false;
        if (status.compareAndSet(INDEX_STATUS.COMPACTION_SCHEDULED, INDEX_STATUS.AVAILABLE))
          ((LocalDatabase) database.getEmbedded()).postponeCompaction(this);
        return false;
      }

      reservationHeld = false;
      if (!status.compareAndSet(INDEX_STATUS.COMPACTION_SCHEDULED, INDEX_STATUS.COMPACTION_IN_PROGRESS))
        // COMPACTION NOT SCHEDULED
        return false;

      // A mark left on this thread by a compaction that did not take it: before any exit, the finally below reads it
      ((LocalDatabase) database.getEmbedded()).takeCompactionDeferredToTheSessionEnd();
      try {
        if (mutable.getDetachedSubIndex() != null) {
          // Issue #12348: a compaction merges what the index serves into a new sub-index and points a new mutable file at it, so on
          // an index whose sub-index could not be attached it would write the partial index out as the whole one and drop the only
          // trace of the loss. Held until REBUILD INDEX (or CHECK DATABASE FIX) replaces the index
          LogManager.instance().log(this, Level.FINE, "Compaction of index '%s' skipped: %s", null, getName(), mutable.getDetachedSubIndex());
          return false;
        }
        return database.getWrappedDatabaseInstance().runWithCompactionReplication(
            () -> new LSMTreeIndexCompactor().compact(this));
      } catch (final TimeoutException e) {
        // IGNORE IT, WILL RETRY LATER
        LogManager.instance().log(this, Level.FINE, "Compaction of index '%s' postponed: %s", null, getName(), e.getMessage());
        return false;
      } finally {
        final LocalDatabase local = (LocalDatabase) database.getEmbedded();
        // Both taken: a session that deferred the round schedules it again when it ends, like a writer that refused the swap
        final boolean retry = local.takeCompactionDeferredToTheSessionEnd() | swapRefused;
        swapRefused = false;
        status.set(INDEX_STATUS.AVAILABLE);
        if (retry)
          local.retryCompaction(this);
      }
    } finally {
      if (reservationHeld)
        // Never reached COMPACTION_IN_PROGRESS: give back the reservation this attempt was going to use. A status that moved on
        // (another caller's compaction, a rebuild) is left as it is
        status.compareAndSet(INDEX_STATUS.COMPACTION_SCHEDULED, INDEX_STATUS.AVAILABLE);
    }
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = new JSONObject();
    json.put("type", getType());

    json.put("bucket", IndexInternal.bucketNameForJSON(getDatabase().getSchema(), getAssociatedBucketId(), name));
    json.put("properties", getPropertyNames());
    json.put("nullStrategy", getNullStrategy());
    json.put("unique", isUnique());
    if (metadata.hasAnyCaseInsensitive())
      json.put("collations", metadata.collations);
    if (!mayHoldLegacyKeys) {
      json.put(CANONICAL_KEYS, true);
      if (getTypeName() != null && LSMTreeIndexAbstract.hasTextKeyOfTypedProperty(getDatabase().getSchema().getTypeOrNull(getTypeName()),
          getPropertyNames(), mutable.binaryKeyTypes))
        json.put(CANONICAL_DECLARED_KEYS, true);
    }
    subMillisKeys.save(json, mutable.binaryKeyTypes);
    return json;
  }

  /** Called by the compaction in progress when a schema change of another thread kept it from swapping its result in (issue #14339). */
  void setSwapRefused() {
    swapRefused = true;
  }

  @Override
  public boolean isCompacting() {
    return status.get() == INDEX_STATUS.COMPACTION_IN_PROGRESS;
  }

  /**
   * TEST SEAM ONLY, package-private: a crash test installs it in the child JVM it kills. Per thread, and a caller sharing its JVM
   * must remove it (null) in a finally, as {@code LSMTreeIndexBulkLoader.setBuildTestHook} is.
   */
  static void setAfterSwapTestHook(final Runnable hook) {
    if (hook == null)
      AFTER_SWAP_TEST_HOOK.remove();
    else
      AFTER_SWAP_TEST_HOOK.set(hook);
  }

  /**
   * TEST SEAM ONLY, package-private (issue #14462): the files of a compaction for which {@code failing} answers true are reported as
   * not forced, as when the disk refuses the fsync. Per thread; the caller removes it (null) in a finally.
   */
  static void setForceFailureTestHook(final Predicate<PaginatedComponent> failing) {
    if (failing == null)
      FORCE_FAILURE_TEST_HOOK.remove();
    else
      FORCE_FAILURE_TEST_HOOK.set(failing);
  }

  /** See {@link #awaitingFill}. */
  @Override
  public boolean isAwaitingFill() {
    return awaitingFill;
  }

  @Override
  public void setAwaitingFill(final boolean awaitingFill) {
    this.awaitingFill = awaitingFill;
  }

  @Override
  public boolean isValid() {
    return valid;
  }

  @Override
  public boolean setStatus(final INDEX_STATUS[] expectedStatuses, final INDEX_STATUS newStatus) {
    for (INDEX_STATUS expectedStatus : expectedStatuses)
      if (this.status.compareAndSet(expectedStatus, newStatus))
        return true;
    return false;
  }

  @Override
  public void close() {
    checkIsValid();
    // last chance to reclaim files retired by a full compaction before the database closes
    dropRetiredCompactedIndexes();
    // #4960: a compaction that is merely SCHEDULED has not started yet, so it is safely cancelled here
    // (its own CAS COMPACTION_SCHEDULED -> COMPACTION_IN_PROGRESS will fail) and the close proceeds.
    // Before this fix the AVAILABLE-only CAS made close() a silent no-op in that state, leaving the
    // index files open and the compactor free to start against a closing database.
    if (status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE)
        || status.compareAndSet(INDEX_STATUS.COMPACTION_SCHEDULED, INDEX_STATUS.UNAVAILABLE)) {
      lock.executeInWriteLock(() -> {
        if (mutable != null)
          mutable.close();
        return null;
      });
    } else if (status.get() == INDEX_STATUS.COMPACTION_IN_PROGRESS)
      // An actually running compaction cannot be cancelled here without corrupting its output: leave it
      // to fail against the closed files, but do it loudly instead of silently skipping the close.
      LogManager.instance().log(this, Level.WARNING,
          "Index '%s' not closed because a compaction is in progress", null, name);
  }

  public void drop() {
    if (status.get() != INDEX_STATUS.UNAVAILABLE)
      if (!status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE))
        throw new NeedRetryException("Error on dropping index '" + name + "' because not available");

    if (mutable == null)
      return;

    lock.executeInWriteLock(() -> {
      try {
        // the whole index is going away: any reader still on a retired file is invalidated anyway
        for (final LSMTreeIndexCompacted retired : retiredCompactedIndexes) {
          try {
            retired.drop();
          } catch (final IOException e) {
            LogManager.instance()
                .log(this, Level.WARNING, "Error on dropping retired compacted index file '%s'", e, retired.getName());
          }
        }
        retiredCompactedIndexes.clear();

        for (final LSMTreeIndexMutable retired : retiredMutables) {
          try {
            retired.drop();
          } catch (final IOException e) {
            LogManager.instance()
                .log(this, Level.WARNING, "Error on deleting old copy of mutable index file %s", e, retired.getName());
          }
        }
        retiredMutables.clear();

        final LSMTreeIndexCompacted subIndex = mutable.getSubIndex();
        if (subIndex != null)
          subIndex.drop();

        mutable.drop();
        return null;
      } finally {
        valid = false;
      }
    });
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public String getMostRecentFileName() {
    return mutable.getName();
  }

  @Override
  public long countEntries() {
    checkIsValid();
    long total = 0;
    final IndexCursor it = iterator(true);
    try {
      // #5635: hasNext() is exact, so every next() yields a live entry. Before that it was optimistic - it answered on
      // the number of live underlying cursors, not on whether they still held a surviving RID - and next() returned
      // null once a trailing run of tombstones left nothing to emit, which this count read as one more entry (#5601:
      // a fully emptied type still reported 1, and only a full compaction cleared it). Dead keys consumed mid-scan are
      // skipped by the cursor and accounted separately in the deadEntriesSkipped stat, so what is counted here is
      // exactly the live entries.
      while (it.hasNext()) {
        it.next();
        ++total;
      }
    } finally {
      // releases the compacted-series retire guards and flushes the scan stats: a full walk of every index is the
      // last place that should leak either
      it.close();
    }
    return total;
  }

  /**
   * {@code read} under the index read lock. A read that cannot reach the index's files because they were retired reads an
   * index that a newer schema generation has replaced, as on an HA replica that applied a compaction while a query still held
   * this instance (issue #12358). That is an {@link IndexReplacedException}, an {@link IndexException} as for an index dropped
   * or rebuilt under a statement, which plans the statement again on the current generation, and retryable on every wire; not
   * the {@link IllegalArgumentException} a missing or closed file is reported with, which a client takes for a bad request.
   * <p>
   * Nor the {@link ConcurrentModificationException} the page manager raises for a page of a file caught in the middle of its
   * drop (issue #12139): marked dropped and closed, but still registered. A replica retiring the superseded files of a
   * compaction leaves them in that state for a moment, and a read resolving them then failed the statement instead of planning
   * it again (issue #13728).
   */
  private <T> T readLive(final Callable<T> read) {
    try {
      return lock.executeInReadLock(read);
    } catch (final IllegalArgumentException | ConcurrentModificationException e) {
      throw replacedOrSelf(mutable, getName(), e);
    }
  }

  /**
   * The failure a read of {@code read} raised, as the caller should see it: an {@link IndexReplacedException} when {@code read}
   * or its compacted sub-index lives in a file that has been retired, {@code e} itself otherwise. Shared by the cursor
   * creation above and by {@link LSMTreeIndexCursor}, which loads its pages lazily and so can meet a file retired after it was
   * created: on an HA replica the files a replicated compaction supersedes are deleted as soon as the generation that no
   * longer reads them is published, while a query of the previous generation may still be iterating (issue #12358).
   */
  static RuntimeException replacedOrSelf(final LSMTreeIndexMutable read, final String indexName, final RuntimeException e) {
    final LSMTreeIndexCompacted subIndex = read.getSubIndex();
    if (!isRetired(read, read.getFileId()) && (subIndex == null || !isRetired(read, subIndex.getFileId())))
      return e;
    return new IndexReplacedException("Index '" + indexName + "' was replaced while it was read: its file is retired", e);
  }

  /** Whether file {@code fileId} has left the database, or is on its way out: a drop purges its pages and closes it before it unlists it. */
  private static boolean isRetired(final LSMTreeIndexMutable read, final int fileId) {
    final ComponentFile file = read.getDatabase().getFileManager().getFileIfExists(fileId);
    return file == null || file.isRetired();
  }

  @Override
  public IndexCursor iterator(final boolean ascendingOrder) {
    checkIsValid();
    return readLive(() -> new LSMTreeIndexCursor(mutable, ascendingOrder));
  }

  @Override
  public IndexCursor iterator(final boolean ascendingOrder, final Object[] fromKeys, final boolean inclusive) {
    checkIsValid();
    if (IntegralKeyBound.hasInexactNumberItem(mutable.binaryKeyTypes, fromKeys)) {
      // A fractional bound of an integral key was truncated to it, so >= 4.5 answered the 4 (issue #14393): it becomes the key that
      // bounds the same keys, a lower bound when ascending, an upper one when descending
      final RangeBound from = IntegralKeyBound.mapNumberRangeBound(mutable.binaryKeyTypes, fromKeys, ascendingOrder, inclusive);
      return from == null ? EMPTY_CURSOR : iterator(ascendingOrder, from.key(), from.inclusive());
    }

    // A bound of a kind the key type cannot hold bounds no entry (issue #10541): it used to be read as "no bound" and answer every one
    if (!canReadAsKeys(fromKeys))
      return EMPTY_CURSOR;
    return readLive(() -> mutable.iterator(ascendingOrder, fromKeys, inclusive));
  }

  @Override
  public IndexCursor range(final boolean ascendingOrder, final Object[] beginKeys, final boolean beginKeysInclusive,
                           final Object[] endKeys, final boolean endKeysInclusive) {
    checkIsValid();
    final byte[] keyTypes = mutable.binaryKeyTypes;
    if (IntegralKeyBound.hasInexactNumberItem(keyTypes, beginKeys) || IntegralKeyBound.hasInexactNumberItem(keyTypes, endKeys)) {
      // A fractional bound of an integral key was truncated to it (issue #14393): each becomes the key that bounds the same keys. The
      // begin bound is the lower one when ascending, the upper one when descending. A range from 5.5 to 5.5, the shape several callers
      // look one key up with, maps to [6, 5] and answers no key, as the equality does
      final RangeBound begin = IntegralKeyBound.mapNumberRangeBound(keyTypes, beginKeys, ascendingOrder, beginKeysInclusive);
      final RangeBound end = IntegralKeyBound.mapNumberRangeBound(keyTypes, endKeys, !ascendingOrder, endKeysInclusive);
      if (begin == null || end == null || IntegralKeyBound.isEmptyKeyRange(keyTypes, ascendingOrder ? begin.key() : end.key(),
          ascendingOrder ? end.key() : begin.key()))
        return EMPTY_CURSOR;
      return range(ascendingOrder, begin.key(), begin.inclusive(), end.key(), end.inclusive());
    }

    if (!canReadAsKeys(beginKeys) || !canReadAsKeys(endKeys))
      return EMPTY_CURSOR;
    return readLive(() -> mutable.range(ascendingOrder, beginKeys, beginKeysInclusive, endKeys, endKeysInclusive));
  }

  /**
   * Finds both bounds on every mutable page and in every compacted series, as opening a cursor does for one of them, and counts the
   * entries between the two positions: exact on a page, by the average of the leaves for the whole ones between two of a series.
   */
  @Override
  public long estimateRange(final Object[] lowerKeys, final boolean lowerInclusive, final Object[] upperKeys,
      final boolean upperInclusive) {
    checkIsValid();
    final byte[] keyTypes = mutable.binaryKeyTypes;
    if (IntegralKeyBound.hasInexactNumberItem(keyTypes, lowerKeys) || IntegralKeyBound.hasInexactNumberItem(keyTypes, upperKeys)) {
      // The keys that bound the same entries, as range() reads them
      final RangeBound lower = IntegralKeyBound.mapNumberRangeBound(keyTypes, lowerKeys, true, lowerInclusive);
      final RangeBound upper = IntegralKeyBound.mapNumberRangeBound(keyTypes, upperKeys, false, upperInclusive);
      return lower == null || upper == null || IntegralKeyBound.isEmptyKeyRange(keyTypes, lower.key(), upper.key()) ? 0L :
          estimateRange(lower.key(), lower.inclusive(), upper.key(), upper.inclusive());
    }
    if (!canReadAsKeys(lowerKeys) || !canReadAsKeys(upperKeys))
      return 0L;
    return readLive(() -> {
      final LSMTreeIndexAbstract.ProbeRange range = mutable.probeRange(lowerKeys, lowerInclusive, upperKeys, upperInclusive);
      final LSMTreeIndexCompacted compacted = mutable.getSubIndex();
      return mutable.estimateRange(range) + (compacted != null ? compacted.estimateRange(range) : 0L);
    });
  }

  /**
   * Whether every component of a lookup key or a range bound can be read as a key of the index (issue #10541). A {@code null} key or
   * component is the lookup of the null key, which is not asked about.
   */
  private boolean canReadAsKeys(final Object[] keys) {
    if (keys == null)
      return true;

    final byte[] keyTypes = mutable.binaryKeyTypes;
    for (int i = 0; i < keys.length && i < keyTypes.length; ++i)
      if (!Type.canBeIndexLookupKey(getDatabase(), keys[i], keyTypes[i]))
        return false;
    return true;
  }

  /**
   * The same question for a key that was converted already, so that a lookup does not convert it twice. A number no integral key
   * equals is no key either: the conversion truncated it, 5.9 read as 5 (issue #14393).
   */
  private boolean areReadAsKeys(final Object[] keys, final Object[] convertedKeys) {
    if (keys == null || convertedKeys == null)
      return true;

    final byte[] keyTypes = mutable.binaryKeyTypes;
    if (IntegralKeyBound.hasInexactNumberItem(keyTypes, keys))
      return false;
    for (int i = 0; i < keys.length && i < convertedKeys.length && i < keyTypes.length; ++i)
      if (!Type.isReadAsIndexKey(keys[i], convertedKeys[i], keyTypes[i]))
        return false;
    return true;
  }

  @Override
  public boolean supportsOrderedIterations() {
    return true;
  }

  @Override
  public boolean isAutomatic() {
    return metadata.hasIndexedProperties();
  }

  @Override
  public int getPageSize() {
    return mutable.getPageSize();
  }

  @Override
  public IndexCursor get(final Object[] keys) {
    return get(keys, -1);
  }

  @Override
  public IndexCursor get(final Object[] keys, final int limit) {
    checkIsValid();
    final Object[] convertedKeys;
    try {
      convertedKeys = convertKeys(keys);
    } catch (final IllegalArgumentException e) {
      LogManager.instance().log(this, Level.FINE, "Lookup key cannot be read as the key types of index '%s': no row", e, getName());
      // A lookup key the declared type cannot read ('7.0' against an INTEGER key; NumberFormatException is an IllegalArgumentException) cannot equal any indexed
      // key: it answers no row, as the same predicate does without the index (issue #8888). A WRITE of such a key
      // still fails in put(), which is the build/insert contract convertIndexKeyOrNull documents.
      return EMPTY_CURSOR;
    }

    // A key of a kind the declared type cannot hold is no key either (issue #10541): the conversion left it as it was, and the key
    // comparison would cast it, or answered null, which is no lookup at all. It equals no indexed key
    if (!areReadAsKeys(keys, convertedKeys))
      return EMPTY_CURSOR;

    if (mayHoldLegacyKeys) {
      final IndexCursor withLegacyEntries = LSMTreeIndexLegacyKeys.get(this, keys, convertedKeys, limit);
      if (withLegacyEntries != null)
        return withLegacyEntries;
    }
    return getConverted(convertedKeys, limit);
  }

  /**
   * A probe of the pages of this index for the uniqueness check of ONE commit, or null when the caller must ask {@link #get} instead:
   * while this transaction may hold pending changes of the keys (a lookup merges them), and for an index that may hold entries under
   * the old spelling of a key ({@link #mayHoldLegacyKeys()}). See {@link KeyProbe}.
   */
  public KeyProbe newKeyProbe() {
    checkIsValid();
    if (mayHoldLegacyKeys || getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN)
      return null;
    return lock.executeInReadLock(() -> {
      final LSMTreeIndexMutable snapshotOf = mutable;
      return new KeyProbe(snapshotOf, snapshotOf.newPageSnapshot());
    });
  }

  /**
   * Answers, for the keys of a commit one after the other, whether this index has no entry for the key, from a snapshot of its mutable
   * pages taken once: true is a promise that {@link #get} answers the key with nothing, false is "do not know, ask {@link #get}". It
   * is meant for the uniqueness check of a commit, where the files of every bucket index of the type are locked until the commit ends:
   * no other transaction adds an entry to a page of the snapshot, so a key the pages lack stays absent for the whole check. A
   * compaction that swaps the index in the middle ends the promises (every answer after it is false).
   * <p>
   * Confined to the thread of the commit and to the time it holds its file locks: the snapshot keeps views of the pages and a
   * position per page that nothing synchronizes, and a write to those pages made by the commit itself (the dangling-entry repair of
   * the uniqueness check) leaves the snapshot stale, so the caller drops the probe after such a write.
   * <p>
   * Nearly every key of a commit is new, so the answer costs no cursor, no result set, and no page fetch, view or result per page
   * and key: the probes of the next key in each page start where the last one ended, which makes a sorted batch a merge instead of
   * a binary search per key.
   */
  public final class KeyProbe {
    private final LSMTreeIndexMutable                      snapshotOf;
    private final LSMTreeIndexMutable.MutablePagesSnapshot pages;

    private KeyProbe(final LSMTreeIndexMutable snapshotOf, final LSMTreeIndexMutable.MutablePagesSnapshot pages) {
      this.snapshotOf = snapshotOf;
      this.pages = pages;
    }

    /**
     * @param keys the keys as {@link #get} takes them
     */
    public boolean holdsNoEntryFor(final Object[] keys) {
      checkIsValid();
      final Object[] convertedKeys;
      try {
        convertedKeys = convertKeys(keys);
      } catch (final IllegalArgumentException e) {
        // as get(): a key the declared type cannot read equals no indexed key
        return true;
      }
      if (!areReadAsKeys(keys, convertedKeys))
        return true;

      return lock.executeInReadLock(() -> mutable == snapshotOf && snapshotOf.holdsNoEntryFor(pages, convertedKeys));
    }
  }

  /**
   * Whether this index may hold entries an older build wrote under the old spelling of a key (issues #12160 and #12233, see
   * {@link LSMTreeIndexAbstract#legacyKeys}): true for an index whose schema entry an older build wrote, false for one this build
   * created or rebuilt. Only such an index pays for the second read of a seek, of a removal and of the uniqueness check
   * ({@link LSMTreeIndexLegacyKeys}).
   */
  public boolean mayHoldLegacyKeys() {
    return mayHoldLegacyKeys;
  }

  /**
   * Records that every entry of this index is under its canonical key, as after a {@code REBUILD INDEX} wrote them all again: the
   * next schema save persists it ({@link #CANONICAL_KEYS}).
   */
  public void markKeysCanonical() {
    mayHoldLegacyKeys = false;
    subMillisKeys.markComplete();
  }

  /** See {@link SubMillisKeys}. */
  public SubMillisKeys getSubMillisKeys() {
    return subMillisKeys;
  }

  /**
   * The entries of keys already converted ({@link #convertLookupKeys}), as they are: no old spelling is read and no holder is dropped
   * (issues #12160 and #12233). For the checks that judge the entries themselves, such as CHECK DATABASE and the uniqueness check
   * under an old spelling.
   */
  public IndexCursor getStored(final Object[] storedKeys) {
    checkIsValid();
    return getConverted(storedKeys, -1);
  }

  /**
   * Whether the record at {@code rid} holds {@code convertedKeys} in this index, as its put() converted them: false for a record that
   * is gone.
   */
  public boolean holdsKey(final RID rid, final Object[] convertedKeys) {
    return LSMTreeIndexLegacyKeys.holdsKey(this, rid, convertedKeys);
  }

  /**
   * The keys an older build wrote for {@code keys}, or null when it wrote them as {@code convertedKeys} or this index holds canonical
   * keys only (issues #12160 and #12233, see {@link LSMTreeIndexAbstract#legacyKeys}).
   *
   * @param convertedKeys {@code keys} after {@link #convertLookupKeys}
   */
  public Object[] legacyKeys(final Object[] keys, final Object[] convertedKeys) {
    return mayHoldLegacyKeys ? mutable.legacyKeys(keys, convertedKeys) : null;
  }

  /**
   * The keys an older build wrote for the value the record at {@code rid} holds under {@code convertedKeys}, or null when it wrote
   * them the same way or the record holds no such value (issues #12160 and #12233). For a caller that has only the converted keys,
   * as the uniqueness check at commit has, and has found an index of the type that {@link #mayHoldLegacyKeys() may hold} old
   * entries: the record is loaded only for a key that can be the canonical key of a list or a number.
   */
  public Object[] legacyKeysOf(final Object[] convertedKeys, final RID rid) {
    return LSMTreeIndexLegacyKeys.legacyKeysOf(this, convertedKeys, rid);
  }

  /** The entries of keys already converted to the declared types: the pending changes of the transaction over the pages. */
  IndexCursor getConverted(final Object[] convertedKeys, final int limit) {
    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN) {
      Set<IndexCursorEntry> txChanges = null;
      // what the pending entries of this key hide from the disk result, or null when they hide nothing (#6970)
      PendingIndexRemovals removals = null;
      int pendingEntries = 0;
      // the entries of an all-null key belong to different records, so a pending removal of one never removes the key (issue #9237)
      final boolean unique = isUnique() && !LSMTreeIndexAbstract.isKeyNull(convertedKeys);

      final Map<TransactionIndexContext.ComparableKey, Map<TransactionIndexContext.IndexKey,
          TransactionIndexContext.IndexKey>> indexChanges = getDatabase().getTransaction()
          .getIndexChanges().getIndexKeys(getName());
      if (indexChanges != null) {
        final Map<TransactionIndexContext.IndexKey, TransactionIndexContext.IndexKey> values = indexChanges.get(
            new TransactionIndexContext.ComparableKey(convertedKeys));
        if (values != null) {
          pendingEntries = values.size();
          for (final TransactionIndexContext.IndexKey value : values.values()) {
            if (value != null) {
              if (unique && PendingIndexRemovals.emptiesUniqueKey(value))
                // ON A UNIQUE INDEX NOTHING SURVIVES A WHOLE-KEY REMOVAL: ANSWER BEFORE ALLOCATING THE FILTER
                return EMPTY_CURSOR;

              // #6970: which disk RIDs a pending entry hides is decided by PendingIndexRemovals
              removals = PendingIndexRemovals.accumulate(removals, value);
              if (value.operation == TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE)
                continue;

              if (txChanges == null)
                txChanges = new HashSet<>();

              txChanges.add(new IndexCursorEntry(convertedKeys, value.rid, 1));

              if (limit > -1 && txChanges.size() > limit)
                // LIMIT REACHED
                return new TempIndexCursor(TypeIndex.cappedTo(txChanges, limit));
            }
          }
        }
      }

      // the disk rows that a pending removal hides do not count towards the limit: each pending entry hides at most one row, so
      // that many more are read and the limit is applied to the merged rows below. A key-wide removal hides every row
      final int diskLimit = removals == null || removals.isKeyWide() || limit < 0 ? limit : (int) Math.min(Integer.MAX_VALUE, (long) limit + pendingEntries);
      final IndexCursor result = readLive(() -> mutable.get(convertedKeys, diskLimit));

      if (txChanges != null || removals != null) {
        if (txChanges == null)
          txChanges = new HashSet<>();

        // MERGE WITH DISK RESULTS, FILTERING OUT REMOVED RIDS
        while (result.hasNext()) {
          final Identifiable next = result.next();
          if (removals != null && removals.hides(next))
            continue;
          txChanges.add(new IndexCursorEntry(convertedKeys, next, 1));
        }
        return new TempIndexCursor(TypeIndex.cappedTo(txChanges, limit));
      }

      return result;
    }

    return readLive(() -> mutable.get(convertedKeys, limit));
  }

  /**
   * The live values of a key as primitive arrays sorted by RID, with the posting statistics a full-text index stores beside them:
   * what {@link #get(Object[])} answers for the key, without an object per value (issue #12458). When the current transaction holds
   * changes to the key that it has not committed, they come from {@link #get(Object[])}, the one place that merges them.
   */
  public LSMTreeIndexPostings getPostings(final Object[] keys) {
    checkIsValid();
    final Object[] convertedKeys;
    try {
      convertedKeys = convertKeys(keys);
    } catch (final IllegalArgumentException e) {
      // as get(): a key the declared type cannot read equals no indexed key
      return new LSMTreeIndexPostings();
    }
    if (!areReadAsKeys(keys, convertedKeys))
      return new LSMTreeIndexPostings();

    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN) {
      final Map<TransactionIndexContext.ComparableKey, Map<TransactionIndexContext.IndexKey, TransactionIndexContext.IndexKey>> indexChanges =
          getDatabase().getTransaction().getIndexChanges().getIndexKeys(getName());
      if (indexChanges != null && indexChanges.containsKey(new TransactionIndexContext.ComparableKey(convertedKeys))) {
        final LSMTreeIndexPostings postings = new LSMTreeIndexPostings();
        try (final IndexCursor cursor = get(keys)) {
          while (cursor.hasNext()) {
            final RID rid = cursor.next().getIdentity();
            if (rid instanceof final FullTextPostingRID posting)
              postings.addRaw(rid.getBucketId(), rid.getPosition(), posting.getTf(), posting.getDocLength());
            else
              postings.addRaw(rid.getBucketId(), rid.getPosition(), 0, 0);
          }
        }
        postings.resolve();
        return postings;
      }
    }

    return readLive(() -> mutable.getPostings(convertedKeys));
  }

  /**
   * Enables or disables BM25 per-posting statistics storage (term frequency + document length). Propagates to the mutable index
   * and, through it, to the compacted sub-index. Used by the full-text index when configured with BM25 similarity.
   */
  public void setStoreTermFrequency(final boolean storeTermFrequency) {
    mutable.setStoreTermFrequency(storeTermFrequency);
  }

  public boolean isStoreTermFrequency() {
    return mutable.isStoreTermFrequency();
  }

  @Override
  public void put(final Object[] keys, final RID[] rids) {
    checkIsValid();
    putConverted(convertWrittenKeys(keys), rids);
  }

  private void putConverted(final Object[] convertedKeys, final RID[] rids) {
    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN) {
      // KEY ADDED AT COMMIT TIME (IN A LOCK)
      final TransactionContext tx = getDatabase().getTransaction();
      for (final RID rid : rids)
        tx.addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.ADD, convertedKeys, rid);
    } else
      lock.executeInReadLock(() -> {
        mutable.put(convertedKeys, rids);
        return null;
      });
  }

  @Override
  public void remove(final Object[] keys) {
    checkIsValid();
    final Object[] convertedKeys = convertWrittenKeys(keys);

    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN)
      // KEY REMOVED AT COMMIT TIME (IN A LOCK)
      getDatabase().getTransaction()
          .addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE, convertedKeys, null);
    else
      lock.executeInReadLock(() -> {
        mutable.remove(convertedKeys);
        return null;
      });

    // #12160, #12233: the entries an older build wrote for this value go too, and only those: the old text is also the key of a
    // STRING
    if (mayHoldLegacyKeys)
      LSMTreeIndexLegacyKeys.removeLegacyEntries(this, keys, convertedKeys);
  }

  @Override
  public void remove(final Object[] keys, final Identifiable rid) {
    checkIsValid();
    final Object[] convertedKeys = convertWrittenKeys(keys);
    removeConverted(convertedKeys, rid);

    // #12160, #12233: the entry an older build wrote for this record's value goes too
    if (mayHoldLegacyKeys && rid != null)
      LSMTreeIndexLegacyKeys.removeLegacyEntry(this, keys, convertedKeys, rid);
  }

  /** Removes the entry of {@code rid} under keys already converted. */
  void removeConverted(final Object[] convertedKeys, final Identifiable rid) {
    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN)
      // KEY REMOVED AT COMMIT TIME (IN A LOCK)
      getDatabase().getTransaction()
          .addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE, convertedKeys,
              rid.getIdentity());
    else
      lock.executeInReadLock(() -> {
        mutable.remove(convertedKeys, rid);
        return null;
      });
  }

  @Override
  public Map<String, Long> getStats() {
    final Map<String, Long> stats = mutable.getStats();
    stats.put("deadEntriesSkipped", statsDeadEntriesSkipped.get());
    stats.put("deadEntriesSkippedSinceFullCompaction", deadEntriesSkippedSinceFullCompaction.get());
    return stats;
  }

  /**
   * Accumulates the dead (tombstone-resolved) keys a finished scan had to skip. A steadily growing value
   * signals tombstone build-up on a delete-heavy index: every range scan pays for the dead run until a full
   * compaction (see {@link com.arcadedb.GlobalConfiguration#INDEX_COMPACTION_FULL_SERIES}) purges it.
   * Surfaced as {@code deadEntriesSkipped} in {@link #getStats()}.
   */
  void addDeadEntriesSkipped(final long skipped) {
    statsDeadEntriesSkipped.addAndGet(skipped);
    deadEntriesSkippedSinceFullCompaction.addAndGet(skipped);
  }

  long getDeadEntriesSkippedSinceFullCompaction() {
    return deadEntriesSkippedSinceFullCompaction.get();
  }

  /** Called once a full compaction is published: the dead entries the scans were paying for are gone. */
  void resetDeadEntriesSkippedSinceFullCompaction() {
    deadEntriesSkippedSinceFullCompaction.set(0);
  }

  /**
   * Checks that both the mutable pages and the compacted sub-index are physically sorted in the order the lookup
   * applies. A mismatch makes every binary search unreliable - lookups silently return fewer records than a scan, or
   * records of unrelated keys - and is exactly the state an index created before #5321 is in after an upgrade, when
   * its keys contain multi-byte UTF-8 characters. Reported as a corrupt index so CHECK DATABASE FIX rebuilds it.
   */
  @Override
  public List<String> checkIntegrity() {
    // The walk must run under the same read lock as every other reader (get(), range(), iterator()):
    // splitIndex() publishes a compaction under the write lock by swapping in a new mutable file and
    // then DROPPING the old one (deleteFile also purges its pages from the page cache). An unlocked
    // walk that captured the old mutable index would fail every remaining page read with "File with
    // id N was not found" and report a healthy index as corrupt. Holding the read lock does not block
    // other readers nor the compaction merge itself - only the final publication waits for the walk.
    return lock.executeInReadLock(() -> {
      final int maxProblems = 20;

      // Issue #12348: a sub-index the load could not attach leaves the index answering from its mutable pages alone. It used to
      // be reported by one log line at load, which the load of a replica, or of a restarted node, repeats and nobody reads, while
      // the node went on serving (and a UNIQUE index enforcing) a partial index that CHECK DATABASE called healthy
      final String detached = mutable.getDetachedSubIndex();
      if (detached != null)
        return List.of(detached + ", the index must be rebuilt");

      final List<String> problems = new ArrayList<>(mutable.checkKeyOrder(maxProblems));

      final LSMTreeIndexCompacted subIndex = mutable.getSubIndex();
      if (subIndex != null && problems.size() < maxProblems)
        problems.addAll(subIndex.checkKeyOrder(maxProblems - problems.size()));

      if (!problems.isEmpty())
        problems.add(0, "the physical key order does not match the current comparator, the index must be rebuilt");

      if (subIndex != null && problems.size() < maxProblems) {
        // Issue #16394: the pages of a compaction killed half way, published by a later one
        final List<String> unwrittenRoots = subIndex.checkSeriesRoots(maxProblems - problems.size());
        if (!unwrittenRoots.isEmpty()) {
          problems.add("the compacted pages are incomplete, the index must be rebuilt");
          problems.addAll(unwrittenRoots);
        }
      }

      return problems;
    });
  }

  /**
   * Reports the verdict of the bounded key-order check the compacted sub-index runs when it is loaded. That check
   * already logged the offending pages, but only under the sub-index's physical name ({@code Paper_0_84306331895885}),
   * which is neither what an operator would search for nor what they would rebuild. Answering here instead routes it
   * through the standard advisory channel: the schema load logs it once per LOGICAL index with the exact
   * {@code REBUILD INDEX} to run, and {@code schema:indexes} / {@code schema:index:<name>} expose it as
   * {@code upgradeWarning}, so the affected set is queryable rather than something to grep out of a startup log
   * (#5802).
   * <p>
   * <b>Scope.</b> Only the compacted sub-index is covered: verifying the mutable pages means walking all of them,
   * which is what {@link #checkIntegrity()} does for CHECK DATABASE and what the open path must not do. So an index
   * small enough never to have been compacted can be mis-ordered and still answer {@code null} here, and the set this
   * feeds on {@code schema:indexes} is "the affected indexes we can name cheaply", not "every affected index".
   * CHECK DATABASE remains the exhaustive answer.
   * <p>
   * <b>Deliberately lock-free</b>, unlike the neighbouring {@link #checkIntegrity()}, which takes the read lock
   * because it walks pages a concurrent compaction could drop underneath it. Two reads happen here and only the
   * second is synchronized: the sub-index REFERENCE is a plain field, so racing a compaction's swap is a benign data
   * race that yields either instance or transiently null; the verdict it then reads is volatile. Every outcome is
   * sound for an advisory - the old instance's verdict was true of the file it was computed from, the new one
   * carries its own, and null merely withholds advice for an instant. Taking the lock would put a getter that every
   * schema listing calls per index behind the compaction's write lock to buy none of that.
   */
  @Override
  public String getUpgradeWarning() {
    final LSMTreeIndexCompacted subIndex = mutable.getSubIndex();
    return subIndex != null ? subIndex.getKeyOrderMismatch() : null;
  }

  @Override
  public LSMTreeIndexAbstract.NULL_STRATEGY getNullStrategy() {
    return mutable.nullStrategy;
  }

  @Override
  public void setNullStrategy(final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    checkIsValid();
    mutable.nullStrategy = nullStrategy;
    if (mutable.getSubIndex() != null)
      mutable.getSubIndex().nullStrategy = nullStrategy;
  }

  @Override
  public int getFileId() {
    return mutable.getFileId();
  }

  @Override
  public boolean isUnique() {
    return mutable.isUnique();
  }

  public LSMTreeIndexMutable getMutableIndex() {
    return mutable;
  }

  @Override
  public PaginatedComponent getComponent() {
    return mutable;
  }

  @Override
  public int getAssociatedBucketId() {
    return metadata.associatedBucketId;
  }

  @Override
  public IndexInternal getAssociatedIndex() {
    if (typeIndex != null)
      return typeIndex.getAssociatedIndex();
    return null;
  }

  @Override
  public String toString() {
    return name;
  }

  protected LSMTreeIndexMutable splitIndex(final int startingFromPage, final LSMTreeIndexCompacted compactedIndex) {
    return splitIndex(startingFromPage, compactedIndex, true);
  }

  protected LSMTreeIndexMutable splitIndex(final int startingFromPage, final LSMTreeIndexCompacted compactedIndex,
      final boolean saveSchema) {
    checkIsValid();
    final DatabaseInternal database = getDatabase();
    if (database.isTransactionActive())
      throw new IllegalStateException("Cannot replace compacted index because a transaction is active");

    final int fileId = mutable.getFileId();

    final LockManager.LOCK_STATUS locked = database.getTransactionManager().tryLockFile(fileId, 0,
        Thread.currentThread());
    if (locked == LockManager.LOCK_STATUS.NO)
      throw new IllegalStateException("Cannot replace compacted index because cannot lock index file " + fileId);

    final AtomicInteger lockedNewFileId = new AtomicInteger(-1);
    swapNotPersisted = false;

    try {
      final LSMTreeIndexMutable prevMutable = mutable;

      // COPY MUTABLE PAGES TO THE NEW FILE
      final LSMTreeIndexMutable result = lock.executeInWriteLock(() -> {
        final int pageSize = mutable.getPageSize();

        final String newName = LSMTreeIndexAbstract.compactionBaseName(mutable.getName()) + "_" + System.nanoTime();

        final LSMTreeIndexMutable newMutableIndex = new LSMTreeIndexMutable(this, database, newName, mutable.isUnique(),
            database.getDatabasePath() + File.separator + newName, mutable.getKeyTypes(), mutable.getStorageKeyTypes(), pageSize,
            LSMTreeIndexMutable.CURRENT_VERSION, compactedIndex, mutable.getNullStrategy());
        newMutableIndex.setStoreTermFrequency(mutable.isStoreTermFrequency());
        database.getSchema().getEmbedded().registerFile(newMutableIndex);

        // Issue #14462: what page 0 of the compacted file published before this swap rewrote it, put back when the swap fails
        int previousPublishedPages = -1;
        try {
          LogManager.instance().log(this, Level.FINE,
              "splitIndex: replaced mutable for index '%s' (oldName='%s' oldFileId=%d) with newName='%s' newFileId=%d",
              null, getName(), mutable.getName(), mutable.getFileId(), newName, newMutableIndex.getFileId());

          // LOCK NEW FILE. #4960: check the outcome instead of ignoring it - the id is brand new so a
          // failure can only be a bug, but proceeding unlocked would corrupt the swap in silence.
          final LockManager.LOCK_STATUS newFileLocked = database.getTransactionManager()
              .tryLockFile(newMutableIndex.getFileId(), 0, Thread.currentThread());
          if (newFileLocked == LockManager.LOCK_STATUS.NO)
            throw new IllegalStateException(
                "Cannot replace compacted index because cannot lock the new index file " + newMutableIndex.getFileId());
          lockedNewFileId.set(newMutableIndex.getFileId());

          final List<MutablePage> modifiedPages = new ArrayList<>(2 + mutable.getTotalPages() - startingFromPage);

          final int publishedPages = compactedIndex.getPublishedTotalPages();
          final MutablePage subIndexMainPage = compactedIndex.setCompactedTotalPages();
          modifiedPages.add(database.getPageManager().updatePageVersion(subIndexMainPage, false));

          // KEEP METADATA AND LEAVE IT EMPTY
          final MutablePage rootPage = newMutableIndex.createNewPage();
          modifiedPages.add(database.getPageManager().updatePageVersion(rootPage, true));

          newMutableIndex.updatePageCount(1);

          for (int i = 0; i < mutable.getTotalPages() - startingFromPage; ++i) {
            final BasePage currentPage = database.getTransaction()
                .getPage(new PageId(database, mutable.getFileId(), i + startingFromPage), pageSize);

            // COPY THE ENTIRE PAGE TO THE NEW INDEX
            final MutablePage newPage = newMutableIndex.createNewPage();

            final ByteBuffer pageContent = currentPage.getContent();
            pageContent.rewind();
            newPage.getContent().put(pageContent);

            modifiedPages.add(database.getPageManager().updatePageVersion(newPage, true));
            newMutableIndex.updatePageCount(i + 2);
          }

          // from here on the header may be on the disk: a failure puts it back
          previousPublishedPages = publishedPages;
          database.getPageManager().writePages(modifiedPages, false);

          newMutableIndex.setCurrentMutablePages(newMutableIndex.getTotalPages() - 1);
          if (compactedIndex.getTotalPages() < 1)
            compactedIndex.updatePageCount(1);

          newMutableIndex.removeTempSuffix();

          // Issue #14462: the header page of the compacted file and the pages of the new mutable file were just written without
          // the WAL and without an fsync, and the new mutable file was just renamed. The schema saved below names them and the
          // files they replace are dropped next, so they are forced first (with their directory entry), and BEFORE the swap is
          // published: a swap published on files that are not durable would take the commits that follow into a file the schema
          // on disk does not name. The series were forced before (makeCompactedFileDurable), so this forces only what the swap
          // wrote. A file that cannot be forced fails the swap here, the replaced files stay the live ones, and the round is
          // rolled back by its caller and retried later. The header goes last: forced, it publishes the series on the disk
          if (!forceFile(database, newMutableIndex))
            throw new IOException("Cannot publish the compaction of index '" + name + "': file '" + newMutableIndex.getName()
                + "' could not be forced to the disk");
          if (!forceFile(database, compactedIndex))
            throw new IOException("Cannot publish the compaction of index '" + name + "': file '" + compactedIndex.getName()
                + "' could not be forced to the disk");
        } catch (final Throwable e) {
          abandonSwap(database, compactedIndex, newMutableIndex, previousPublishedPages, e);
          throw e;
        }

        // SWAP OLD WITH NEW INDEX IN EXCLUSIVE LOCK (NO READ/WRITE ARE POSSIBLE IN THE MEANTIME)
        mutable = newMutableIndex;
        updateCaseInsensitiveKeys();

        ((LocalSchema) database.getSchema()).setMigratedFileId(fileId, newMutableIndex.getFileId(), false);
        if (saveSchema)
          // Persisted only once an HA compaction is published (issue #11240), at once otherwise. A failure is reported, not
          // logged and passed over: the old file is dropped only once the schema on disk no longer names it.
          // The deferred save takes no lock of the database (issue #14339): it runs inside the recording session of the compaction, and
          // a schema change on the leader needs that session, so none can be open then. Waiting for the lock would deadlock with a
          // schema change that already has it and waits for the session
          database.getWrappedDatabaseInstance().runOnceCompactionIsPublished(-1, () -> {
            try {
              database.getSchema().getEmbedded().saveConfigurationOrThrow();
            } catch (final IOException e) {
              swapNotPersisted = true;
              throw e;
            }
          });
        return newMutableIndex;
      });

      // Issue #12236: the new mutable file stays locked until the cluster knows it (an HA compaction publishes it later), so
      // a commit that resolves this index from now on cannot ship its entries into it ahead of the entry creating it
      if (database.getWrappedDatabaseInstance().keepLockedUntilCompactionIsPublished(lockedNewFileId.get()))
        lockedNewFileId.set(-1);

      final Runnable afterSwapHook = AFTER_SWAP_TEST_HOOK.get();
      if (afterSwapHook != null)
        afterSwapHook.run();

      if (prevMutable != null)
        // Kept until an HA compaction is published (issue #11240), so a leader that loses the entry still has it
        database.getWrappedDatabaseInstance().runOnceCompactionIsPublished(prevMutable.getFileId(), () -> {
          if (swapNotPersisted) {
            // The schema on disk still names the old file: a restart reopens the index on it, so it stays
            LogManager.instance().log(this, Level.WARNING,
                "Keeping the old copy of mutable index file %s: the schema that replaces it could not be saved", null, prevMutable);
            return;
          }
          // Under the old file's lock, as the swap above: deferred, the drop no longer runs inside it, and a commit still
          // holding that lock must not have the file dropped underneath it. Standalone the lock is still held here (the
          // same thread, ALREADY_LOCKED) and is not released early
          final LockManager.LOCK_STATUS dropLocked = database.getTransactionManager().tryLockFile(fileId,
              database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT), Thread.currentThread());
          if (dropLocked == LockManager.LOCK_STATUS.NO) {
            // a commit still holds the old file: retried at the next round, like a retired compacted file
            retiredMutables.add(prevMutable);
            return;
          }
          try {
            prevMutable.drop();
          } catch (final IOException e) {
            LogManager.instance().log(this, Level.WARNING, "Error on deleting old copy of mutable index file %s", e,
                prevMutable);
          } finally {
            if (dropLocked == LockManager.LOCK_STATUS.YES)
              database.getTransactionManager().unlockFile(fileId, Thread.currentThread());
          }
        });

      return result;

    } finally {
      final Integer lockedFileId = lockedNewFileId.get();
      database.getTransactionManager().unlockFile(lockedFileId, Thread.currentThread());

      if (locked == LockManager.LOCK_STATUS.YES)
        // RELEASE THE DELETED FILE ONLY IF THE LOCK WAS ACQUIRED HERE
        database.getTransactionManager().unlockFile(fileId, Thread.currentThread());
    }
  }

  /**
   * Undoes a swap that failed before it was published (issue #14462): the header page of the compacted file names again what
   * it named before, so the series of the round stay unpublished as after any failed round (#4946) and are overwritten by the
   * next one, and the new mutable file, which nothing names, is dropped. The replaced files stay the live ones. A failure here
   * is attached to {@code cause}, which the caller throws.
   *
   * @param previousPublishedPages what the header named before the swap, or -1 when the swap failed before it could write it
   */
  private static void abandonSwap(final DatabaseInternal database, final LSMTreeIndexCompacted compactedIndex,
      final LSMTreeIndexMutable newMutableIndex, final int previousPublishedPages, final Throwable cause) {
    if (previousPublishedPages > -1)
      try {
        final MutablePage header = compactedIndex.setCompactedTotalPages(previousPublishedPages);
        database.getPageManager().writePages(List.of(database.getPageManager().updatePageVersion(header, false)), false);
      } catch (final Throwable e) {
        cause.addSuppressed(e);
      }
    try {
      newMutableIndex.drop();
    } catch (final Throwable e) {
      cause.addSuppressed(e);
    }
  }

  public long build(final int buildIndexBatchSize, final boolean sharesCallerTransaction,
      final BuildIndexCallback callback) {
    checkIsValid();
    final AtomicLong total = new AtomicLong();
    final long LOG_INTERVAL = 10000; // Log every 10K records

    if (metadata.propertyNames == null || metadata.propertyNames.isEmpty())
      throw new IndexException("Cannot rebuild index '" + name + "' because metadata information are missing");

    final DatabaseInternal db = getDatabase();

    if (status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE)) {

      LogManager.instance().log(this, Level.INFO, "Building index '%s' on %s...", name,
          getTypeName() + metadata.propertyNames);

      final long startTime = System.currentTimeMillis();

      db.scanBucket(db.getSchema().getBucketById(metadata.associatedBucketId).getName(), record -> {
        final Document source = IndexInternal.buildSourceRecord(db, record, sharesCallerTransaction);
        // what DocumentIndexer#addToIndex and put() do, with the keys converted as the ones of a stored record (issue #15035). The
        // isMaintainedInTransaction guard of addToIndex only turns away a COLUMNAR index, which this class never is
        final RID rid = record.getIdentity();
        db.getIndexer().forEachIndexKey(LSMTreeIndex.this, source, keys -> {
          checkIsValid();
          putConverted(normalizeKeysForBulkBuild(keys, rid), new RID[] { rid });
        });
        total.incrementAndGet();
        IndexBuildTestHooks.recordIndexed(LSMTreeIndex.this, record.getIdentity());

        // Periodic progress logging
        if (total.get() % LOG_INTERVAL == 0) {
          final long elapsed = System.currentTimeMillis() - startTime;
          final double rate = total.get() / (elapsed / 1000.0);
          LogManager.instance().log(this, Level.INFO, "Building index '%s': processed %d records (%.0f records/sec)...",
              name, total.get(), rate);
        }

        IndexInternal.commitBuildBatch(db, total.get(), buildIndexBatchSize, sharesCallerTransaction);

        if (callback != null)
          callback.onDocumentIndexed(source, total.get());

        return true;
      }, (rid, exception) -> {
        // Propagate callback failures (e.g. DuplicatedKeyException from a unique-index build on pre-existing duplicates)
        // instead of swallowing them with a SEVERE log, which would leave the index silently inconsistent.
        if (exception instanceof RuntimeException re)
          throw re;
        throw new IndexException("Error on building index '" + name + "' at record " + rid, exception);
      });

      // Completion logging
      final long elapsed = System.currentTimeMillis() - startTime;
      LogManager.instance().log(this, Level.INFO, "Completed building index '%s': processed %d records in %dms", name,
          total.get(), elapsed);

      status.set(INDEX_STATUS.AVAILABLE);

    } else
      throw new NeedRetryException("Error on building index '" + name + "' because not available");

    return total.get();
  }

  /** The keys of the stored record {@code rid} as a build writes them: a value the key type cannot read is refused naming the record. */
  Object[] normalizeKeysForBulkBuild(final Object[] keys, final RID rid) {
    try {
      return convertWrittenKeys(keys);
    } catch (final IllegalArgumentException e) {
      // the conversion to the key type (Type#convert) raises it for a value it cannot read and for nothing else
      throw IndexInternal.unreadableStoredKey(this, rid, e);
    }
  }

  @Override
  public Object[] convertLookupKeys(final Object[] keys) {
    return convertKeys(keys);
  }

  @Override
  public Object[] convertWrittenKeys(final Object[] keys) {
    // the array is the one convertKeys() has just allocated
    return LSMTreeIndexAbstract.toWrittenKeys(convertKeys(keys), mutable.binaryKeyTypes);
  }

  protected RWLockContext getLock() {
    return lock;
  }

  private Object[] convertKeys(final Object[] keys) {
    // Delegates to the query-side declared-type narrowing (insert side and query side of the exact comparison
    // #5932 was about must never drift apart again, see #5966).
    final LSMTreeIndexMutable m = mutable;
    return m.convertKeysToDeclaredTypes(keys, m.binaryKeyTypes);
  }

  /**
   * Propagates CI collation flags from metadata to the mutable (and compacted) index's boolean array.
   */
  private void updateCaseInsensitiveKeys() {
    if (metadata != null && metadata.hasAnyCaseInsensitive()) {
      final boolean[] flags = new boolean[metadata.propertyNames.size()];
      for (int i = 0; i < flags.length; i++)
        flags[i] = metadata.isCaseInsensitive(i);
      mutable.caseInsensitiveKeys = flags;
      if (mutable.getSubIndex() != null)
        mutable.getSubIndex().caseInsensitiveKeys = flags;
    }
  }

  private void checkIsValid() {
    if (!valid)
      throw new StaleIndexException("Index '" + name + "' is not valid. Probably has been drop or rebuilt");
  }

  DatabaseInternal getDatabase() {
    return mutable.getDatabase();
  }
}
