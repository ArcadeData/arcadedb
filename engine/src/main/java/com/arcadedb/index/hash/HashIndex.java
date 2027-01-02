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
package com.arcadedb.index.hash;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.engine.ComponentFactory;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.EmptyIndexCursor;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexFactoryHandler;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IntegralKeyBound;
import com.arcadedb.index.PendingIndexRemovals;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.SubMillisKeys;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.IndexBuilder;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.RWLockContext;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoField;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Level;

/**
 * Extendible hash index for O(1) equality lookups.
 * <p>
 * Does NOT support ordered iteration / range queries.
 * Backed by {@link HashIndexBucket} which manages the actual paginated file.
 */
public class HashIndex implements IndexInternal {
  private static final IndexCursor EMPTY_CURSOR = new EmptyIndexCursor();

  // Test seam: runs in replaceBucket() before the swap, and once the swap is published and saved, before the previous file is dropped
  private static final ThreadLocal<Consumer<SwapPhase>> SWAP_TEST_HOOK = new ThreadLocal<>();

  /** The points of {@link #replaceBucket} a test can stop at. */
  enum SwapPhase {BEFORE_SWAP, AFTER_SWAP}

  // The name the index answers to. It is the name of its file until a rebuild in place gives it a new file
  // (replaceBucket), which keeps the index and its name: the schema entry then carries it as the logical name of the new
  // file, and a load restores it (restoreLogicalName), as for an LSM index a compaction swapped (issue #9213)
  private volatile String                      name;
  private final RWLockContext                  lock   = new RWLockContext();
  protected final AtomicReference<INDEX_STATUS> status = new AtomicReference<>(INDEX_STATUS.AVAILABLE);
  private TypeIndex                            typeIndex;
  private boolean                              valid  = true;
  private IndexMetadata                        metadata;
  // Replaced by replaceBucket() under the write lock; read without it by the accessors, hence volatile
  protected volatile HashIndexBucket           bucket;
  // See IndexInternal#isAwaitingFill()
  private volatile boolean                     awaitingFill;
  // CI collation flags per key component, mirrored from `metadata` - see #7766. `LSMTreeIndexAbstract` keeps the
  // same kind of array for the same reason: HashIndexBucket has no collation concept of its own, so folding must
  // happen here, in convertKeys(), on both the write and the lookup side.
  private boolean[]                            caseInsensitiveKeys;
  // Whether every entry is under the key LSMTreeIndexAbstract#convertKey gives (issue #14794): true for an index this build created
  // or rebuilt, whose schema entry carries LSMTreeIndex#CANONICAL_KEYS; false for one a load finds without it, which an older build
  // wrote and which may hold a floating point number or a list of a property whose values keep their own types under its Java text
  // ("2.0"). Such an index keeps converting its keys as that build did, so that its writes and its lookups agree with what it holds,
  // until a REBUILD INDEX writes every entry again (replaceBucket). Flipped under the write lock with the bucket, hence volatile
  private volatile boolean                     canonicalKeys;
  // A REBUILD INDEX made the keys canonical and the schema session that ships the marker has yet to run (takeCanonicalKeysChange)
  private volatile boolean                     canonicalKeysChangePending;
  // The warning that an index with legacy keys answers apart a number its canonical key would not was logged already
  private volatile boolean                     legacyKeysWarned;
  // Whether the DATETIME_MICROS and DATETIME_NANOS keys keep every digit of the record (issue #16039)
  private final SubMillisKeys                  subMillisKeys = new SubMillisKeys();

  // ─── FACTORY HANDLERS ────────────────────────────────────

  public static class HashIndexFactoryHandler implements IndexFactoryHandler {
    // Layout version given to the files created from now on. Always the current one; the tests of the read path of the
    // indexes created before #5712 lower it to create a file in the legacy sorted layout.
    static volatile int layoutVersion = HashIndexBucket.CURRENT_VERSION;

    @Override
    public IndexInternal create(final IndexBuilder<?> builder) {
      // Refuse a key type the bucket cannot encode BEFORE any file is created, so the failure names the type instead
      // of surfacing on the first insert as an unsupported-key-type error (issue #5677).
      HashIndexBucket.checkSupportedKeyTypes(builder.getIndexName(), builder.getKeyTypes());

      // Use the hash default (4KB, 16KB for variable-width keys; vs 256KB for LSM) when the caller did not ask for a page size. Asking IS
      // distinguishable from not asking (issue #5713): the builder carries an explicit unset marker, so an explicit
      // 262144 now reaches HashIndexBucket and is refused for exceeding the 16-bit addressing limit, instead of being
      // silently remapped to the default - which used to make that one value impossible to request.
      final int pageSize = builder.getPageSize(HashIndexBucket.defaultPageSize(builder.getKeyTypes()));
      return new HashIndex(builder.getDatabase(), builder.getIndexName(), builder.isUnique(), builder.getFilePath(),
          ComponentFile.MODE.READ_WRITE, builder.getKeyTypes(), pageSize, builder.getNullStrategy(), layoutVersion);
    }
  }

  public static class PaginatedComponentFactoryHandlerUnique implements ComponentFactory.PaginatedComponentFactoryHandler {
    @Override
    public PaginatedComponent createOnLoad(final DatabaseInternal database, final String name, final String filePath, final int id,
        final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
      final HashIndex index = new HashIndex(database, name, true, filePath, id, mode, pageSize, version);
      return index.bucket;
    }
  }

  public static class PaginatedComponentFactoryHandlerNotUnique implements ComponentFactory.PaginatedComponentFactoryHandler {
    @Override
    public PaginatedComponent createOnLoad(final DatabaseInternal database, final String name, final String filePath, final int id,
        final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
      final HashIndex index = new HashIndex(database, name, false, filePath, id, mode, pageSize, version);
      return index.bucket;
    }
  }

  // ─── CONSTRUCTORS ────────────────────────────────────────

  /**
   * Called at creation time.
   * <p>
   * {@code pageSize} must already be resolved: "the caller did not ask for one" is a state of {@link IndexBuilder},
   * not of this constructor, and {@code HashIndexFactoryHandler} turns it into {@link HashIndexBucket#DEF_PAGE_SIZE}
   * before getting here. A value this class cannot use is therefore an error rather than a request for the default,
   * and {@link HashIndexBucket#checkSupportedPageSize} reports it naming the legal range. Keeping a second silent
   * fallback here would put the default in two layers and hide such a call (#5713).
   */
  public HashIndex(final DatabaseInternal database, final String name, final boolean unique, final String filePath,
      final ComponentFile.MODE mode, final Type[] keyTypes, final int pageSize,
      final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    this(database, name, unique, filePath, mode, keyTypes, pageSize, nullStrategy, HashIndexBucket.CURRENT_VERSION);
  }

  HashIndex(final DatabaseInternal database, final String name, final boolean unique, final String filePath,
      final ComponentFile.MODE mode, final Type[] keyTypes, final int pageSize,
      final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy, final int layoutVersion) {
    try {
      this.name = name;
      this.metadata = new IndexMetadata(null, null, -1);
      this.canonicalKeys = true;
      this.bucket = new HashIndexBucket(this, database, name, unique, filePath, mode, keyTypes, pageSize, nullStrategy,
          layoutVersion);
    } catch (final IOException e) {
      throw new IndexException("Error on creating hash index '" + name + "'", e);
    }
  }

  /**
   * Called at load time.
   */
  public HashIndex(final DatabaseInternal database, final String name, final boolean unique, final String filePath,
      final int id, final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
    // The name passed here is the component name parsed from the on-disk file, which is ALREADY in its
    // encoded form. Re-encoding it would double-encode special characters (e.g. "%7E" -> "%257E") so the
    // wrapper name no longer matches the persisted schema entry, breaking inherited-index lookups on
    // multi-label/inherited types after a restart (#4454).
    this.name = name;
    this.metadata = new IndexMetadata(null, null, -1);
    this.bucket = new HashIndexBucket(this, database, name, unique, filePath, id, mode, pageSize, version);
  }

  // ─── INDEX INTERFACE ─────────────────────────────────────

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
      // a lookup key the declared type cannot read equals no indexed key: no row, as without the index (issue #8888)
      LogManager.instance().log(this, Level.FINE, "Lookup key cannot be read as the key types of index '%s': no row", e, getName());
      return EMPTY_CURSOR;
    }

    // A key of a kind the declared type cannot hold is no key either, and equals no indexed key (issue #10541)
    if (!areReadAsKeys(keys, convertedKeys))
      return EMPTY_CURSOR;

    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN) {
      Set<IndexCursorEntry> txChanges = null;
      // what the pending entries of this key hide from the disk result, or null when they hide nothing (#6970)
      PendingIndexRemovals removals = null;
      int pendingEntries = 0;
      // the entries of an all-null key belong to different records, so a pending removal of one never removes the key (issue #9237)
      final boolean unique = isUnique() && !LSMTreeIndexAbstract.isKeyNull(convertedKeys);

      final Map<TransactionIndexContext.ComparableKey, Map<TransactionIndexContext.IndexKey, TransactionIndexContext.IndexKey>> indexChanges =
          getDatabase().getTransaction().getIndexChanges().getIndexKeys(getName());
      if (indexChanges != null) {
        final Map<TransactionIndexContext.IndexKey, TransactionIndexContext.IndexKey> values =
            indexChanges.get(new TransactionIndexContext.ComparableKey(convertedKeys));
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
                return new TempIndexCursor(TypeIndex.cappedTo(txChanges, limit));
            }
          }
        }
      }

      // the disk rows that a pending removal hides do not count towards the limit: each pending entry hides at most one row, so
      // that many more are read and the limit is applied to the merged rows below. A key-wide removal hides every row
      final int diskLimit = removals == null || removals.isKeyWide() || limit < 0 ? limit : (int) Math.min(Integer.MAX_VALUE, (long) limit + pendingEntries);
      final IndexCursor result = lock.executeInReadLock(() -> getDiskResult(convertedKeys, diskLimit));

      if (txChanges != null || removals != null) {
        if (txChanges == null)
          txChanges = new HashSet<>();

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

    return lock.executeInReadLock(() -> getDiskResult(convertedKeys, limit));
  }

  private IndexCursor getDiskResult(final Object[] convertedKeys, final int limit) {
    try {
      final List<RID> rids = bucket.get(convertedKeys, isUnique() && !LSMTreeIndexAbstract.isKeyNull(convertedKeys) ? 1 : limit);
      if (rids.isEmpty())
        return EMPTY_CURSOR;

      // Upgrade bare RIDs from bucket storage to DatabaseRIDs at the cursor (user API) boundary so cursor.next().asDocument() resolves correctly.
      final DatabaseInternal db = getDatabase();
      final List<IndexCursorEntry> entries = new ArrayList<>(rids.size());
      for (final RID rid : rids)
        entries.add(new IndexCursorEntry(convertedKeys, rid instanceof DatabaseRID ? rid : db.newRID(rid.getBucketId(), rid.getPosition()), 1));
      return new TempIndexCursor(entries);
    } catch (final IOException e) {
      throw new IndexException("Error on hash index lookup for '" + name + "'", e);
    }
  }

  @Override
  public void put(final Object[] keys, final RID[] rids) {
    checkIsValid();
    putConverted(keys, convertWrittenKeys(keys), rids);
  }

  private void putConverted(final Object[] keys, final Object[] convertedKeys, final RID[] rids) {
    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN) {
      final TransactionContext tx = getDatabase().getTransaction();
      for (final RID rid : rids)
        tx.addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.ADD, convertedKeys, rid);
    } else {
      // The null strategy is enforced where the entry reaches the index, which is the commit for a transaction: exactly
      // when the LSM index does it (issue #9074)
      checkForNulls(keys);
      lock.executeInReadLock(() -> {
        try {
          for (final RID rid : rids)
            bucket.put(convertedKeys, rid);
        } catch (final IOException e) {
          throw new IndexException("Error on hash index put for '" + name + "'", e);
        }
        return null;
      });
    }
  }

  @Override
  public void remove(final Object[] keys) {
    checkIsValid();
    final Object[] convertedKeys = convertWrittenKeys(keys);

    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN)
      getDatabase().getTransaction()
          .addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE, convertedKeys, null);
    else
      lock.executeInReadLock(() -> {
        try {
          bucket.remove(convertedKeys);
        } catch (final IOException e) {
          throw new IndexException("Error on hash index remove for '" + name + "'", e);
        }
        return null;
      });
  }

  @Override
  public void remove(final Object[] keys, final Identifiable rid) {
    checkIsValid();

    // rid may be null when the transaction commit layer replays a remove-all-for-key operation
    // (originally queued via remove(keys) without a specific RID) - fall back accordingly.
    if (rid == null) {
      remove(keys);
      return;
    }

    final Object[] convertedKeys = convertWrittenKeys(keys);

    if (getDatabase().getTransaction().getStatus() == TransactionContext.STATUS.BEGUN)
      getDatabase().getTransaction()
          .addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE, convertedKeys, rid.getIdentity());
    else
      lock.executeInReadLock(() -> {
        try {
          bucket.remove(convertedKeys, rid.getIdentity());
        } catch (final IOException e) {
          throw new IndexException("Error on hash index remove for '" + name + "'", e);
        }
        return null;
      });
  }

  // Only a put is checked. A remove can never add an entry, and refusing it would leave undeletable the rows a hash index
  // already holds under a key with a null (the strategy was stored but not enforced before #9074). A lookup is lenient for
  // the same reason: it asks for a key, it does not add one.
  private void checkForNulls(final Object[] keys) {
    LSMTreeIndexAbstract.checkForNulls(bucket.nullStrategy, getTypeName(), getPropertyNames(), keys);
  }

  @Override
  public long countEntries() {
    checkIsValid();
    try {
      return bucket.countEntries();
    } catch (final IOException e) {
      throw new IndexException("Error counting hash index entries for '" + name + "'", e);
    }
  }

  @Override
  public Schema.INDEX_TYPE getType() {
    return Schema.INDEX_TYPE.HASH;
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
  public String getName() {
    return name;
  }

  @Override
  public LSMTreeIndexAbstract.NULL_STRATEGY getNullStrategy() {
    return bucket.nullStrategy;
  }

  @Override
  public void setNullStrategy(final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    checkIsValid();
    bucket.nullStrategy = nullStrategy;
  }

  @Override
  public boolean isUnique() {
    return bucket.isUnique();
  }

  @Override
  public int getAssociatedBucketId() {
    return metadata.associatedBucketId;
  }

  @Override
  public boolean supportsOrderedIterations() {
    return false;
  }

  @Override
  public boolean isAutomatic() {
    return metadata.hasIndexedProperties();
  }

  // ─── INDEX INTERNAL ──────────────────────────────────────

  @Override
  public long build(final int buildIndexBatchSize, final boolean sharesCallerTransaction,
      final BuildIndexCallback callback) {
    checkIsValid();
    final AtomicLong total = new AtomicLong();

    if (metadata.propertyNames == null || metadata.propertyNames.isEmpty())
      throw new IndexException("Cannot rebuild index '" + name + "' because metadata information are missing");

    final DatabaseInternal db = getDatabase();

    if (status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE)) {
      LogManager.instance().log(this, Level.INFO, "Building hash index '%s' on %d properties...", name, metadata.propertyNames.size());

      final long startTime = System.currentTimeMillis();

      db.scanBucket(db.getSchema().getBucketById(metadata.associatedBucketId).getName(), record -> {
        final Document source = IndexInternal.buildSourceRecord(db, record, sharesCallerTransaction);
        // what DocumentIndexer#addToIndex and put() do, with the keys converted as the ones of a stored record (issue #15035). The
        // isMaintainedInTransaction guard of addToIndex only turns away a COLUMNAR index, which this class never is
        final RID rid = record.getIdentity();
        db.getIndexer().forEachIndexKey(HashIndex.this, source, keys -> {
          checkIsValid();
          putConverted(keys, convertStoredKeys(keys, rid), new RID[] { rid });
        });
        total.incrementAndGet();
        IndexBuildTestHooks.recordIndexed(HashIndex.this, record.getIdentity());

        if (total.get() % 10_000 == 0) {
          final long elapsed = System.currentTimeMillis() - startTime;
          final double rate = total.get() / (elapsed / 1000.0);
          LogManager.instance().log(this, Level.INFO, "Building hash index '%s': processed %d records (%.0f records/sec)...",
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
        throw new IndexException("Error on building hash index '" + name + "' at record " + rid, exception);
      });

      final long elapsed = System.currentTimeMillis() - startTime;
      LogManager.instance().log(this, Level.INFO, "Completed building hash index '%s': processed %d records in %dms",
          name, total.get(), elapsed);

      status.set(INDEX_STATUS.AVAILABLE);
    } else
      throw new NeedRetryException("Error on building index '" + name + "' because not available");

    return total.get();
  }

  @Override
  public boolean compact() {
    // Hash indexes don't need compaction
    return false;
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
            indexJSON.getString("nullStrategy", LSMTreeIndexAbstract.NULL_STRATEGY.ERROR.name()));

    setNullStrategy(nullStrategy);

    if (indexJSON.has("typeName"))
      this.metadata.typeName = indexJSON.getString("typeName");
    if (indexJSON.has("properties")) {
      final var jsonArray = indexJSON.getJSONArray("properties");
      this.metadata.propertyNames = new ArrayList<>();
      for (int i = 0; i < jsonArray.length(); i++)
        metadata.propertyNames.add(jsonArray.getString(i));
    }
    final var collationsJSON = indexJSON.getJSONArray("collations", null);
    if (collationsJSON != null)
      metadata.collations = collationsJSON.toListOfStrings();

    // #14794: the entry an older build wrote has no marker, and its entries may still spell a key as that build did
    canonicalKeys = indexJSON.getBoolean(LSMTreeIndex.CANONICAL_KEYS, false);
    subMillisKeys.load(indexJSON);
    updateCaseInsensitiveKeys();
  }

  /** See {@link LSMTreeIndex#checkKeysOfDeclaredProperties}: such an index goes on converting its keys as the build that wrote it. */
  public void checkKeysOfDeclaredProperties(final DocumentType type, final JSONObject indexJSON) {
    if (canonicalKeys && !indexJSON.getBoolean(LSMTreeIndex.CANONICAL_DECLARED_KEYS, false)
        && LSMTreeIndexAbstract.hasTextKeyOfTypedProperty(type, metadata.propertyNames, getBinaryKeyTypes()))
      canonicalKeys = false;
  }

  /**
   * Whether every entry of this index is under its canonical key (issue #14794): false for an index whose schema entry an older build
   * wrote, until a {@code REBUILD INDEX}.
   */
  public boolean hasCanonicalKeys() {
    return canonicalKeys;
  }

  /**
   * Records that every entry of this index is under its canonical key: the next schema save persists it
   * ({@link LSMTreeIndex#CANONICAL_KEYS}).
   */
  public void markKeysCanonical() {
    canonicalKeys = true;
    subMillisKeys.markComplete();
  }

  /** See {@link SubMillisKeys}. */
  public SubMillisKeys getSubMillisKeys() {
    return subMillisKeys;
  }

  /**
   * Whether a rebuild in place made the keys of this index canonical since the last call, which clears it: the caller then ships the
   * marker in a schema session (see {@code InPlaceRebuildStrategy.HashStrategy#afterBucketIndexRebuilt}).
   */
  public boolean takeCanonicalKeysChange() {
    if (!canonicalKeysChangePending)
      return false;
    canonicalKeysChangePending = false;
    return true;
  }

  /**
   * Propagates CI collation flags from {@link #metadata} to {@link #caseInsensitiveKeys}, mirroring
   * {@code LSMTreeIndex.updateCaseInsensitiveKeys()} - see #7766.
   */
  private void updateCaseInsensitiveKeys() {
    if (metadata != null && metadata.hasAnyCaseInsensitive()) {
      final boolean[] flags = new boolean[metadata.propertyNames.size()];
      for (int i = 0; i < flags.length; i++)
        flags[i] = metadata.isCaseInsensitive(i);
      caseInsensitiveKeys = flags;
    }
  }

  @Override
  public boolean setStatus(final INDEX_STATUS[] expectedStatuses, final INDEX_STATUS newStatus) {
    for (final INDEX_STATUS expectedStatus : expectedStatuses)
      if (this.status.compareAndSet(expectedStatus, newStatus))
        return true;
    return false;
  }

  @Override
  public void close() {
    checkIsValid();
    if (status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE)) {
      lock.executeInWriteLock(() -> {
        if (bucket != null)
          bucket.close();
        return null;
      });
    }
  }

  @Override
  public void drop() {
    if (status.get() != INDEX_STATUS.UNAVAILABLE)
      if (!status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE))
        throw new NeedRetryException("Error on dropping index '" + name + "' because not available");

    if (bucket == null)
      return;

    lock.executeInWriteLock(() -> {
      try {
        bucket.drop();
        return null;
      } catch (final IOException e) {
        throw new IndexException("Error dropping hash index '" + name + "'", e);
      } finally {
        valid = false;
      }
    });
  }

  @Override
  public Map<String, Long> getStats() {
    final Map<String, Long> stats = new HashMap<>();
    stats.put("totalEntries", (long) bucket.getTotalEntries());
    stats.put("globalDepth", (long) bucket.getGlobalDepth());
    return stats;
  }

  @Override
  public int getFileId() {
    return bucket.getFileId();
  }

  @Override
  public PaginatedComponent getComponent() {
    return bucket;
  }

  @Override
  public Type[] getKeyTypes() {
    return bucket.keyTypes;
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    // The types declared by the schema, not the ones the bucket writes on the page: callers compare these against
    // other indexes' key types and use them to coerce user-supplied values.
    return bucket.declaredKeyTypes;
  }

  @Override
  public List<Integer> getFileIds() {
    return Collections.singletonList(getFileId());
  }

  @Override
  public List<String> checkIntegrity() {
    return bucket.checkMetadataIntegrity();
  }

  @Override
  public void setTypeIndex(final TypeIndex typeIndex) {
    this.typeIndex = typeIndex;
  }

  @Override
  public TypeIndex getTypeIndex() {
    return typeIndex;
  }

  @Override
  public int getPageSize() {
    return bucket.getPageSize();
  }

  /**
   * An index created before the page-size guard of #5713 can carry a page size its bucket pages cannot address, and any
   * new file built from that configuration would be refused. A rebuild drops the index before recreating it, so
   * carrying the value over would delete the index and then fail to build its replacement. Falling back to the default
   * makes the rebuild the repair the corruption message promises, and lets a bucket or a sub type be added to a type
   * that carries such an index.
   */
  @Override
  public int getPageSizeForNewFile() {
    final int pageSize = getPageSize();
    if (!HashIndexBucket.isSupportedPageSize(pageSize))
      return HashIndexBucket.defaultPageSize(bucket.keyTypes);
    // A rebuild is also how an index created before #5712 moves to the current layout: the 64 KB it was given by default
    // is the one size that layout no longer wants, so it takes the new default instead of carrying it over
    return !bucket.tagged && pageSize == HashIndexBucket.LEGACY_DEF_PAGE_SIZE ?
        HashIndexBucket.defaultPageSize(bucket.keyTypes) :
        pageSize;
  }

  /** A rebuild in place marks the index as compacting for the time of its build and swap: a DROP is refused meanwhile. */
  @Override
  public boolean isCompacting() {
    return status.get() == INDEX_STATUS.COMPACTION_IN_PROGRESS;
  }

  @Override
  public boolean isAwaitingFill() {
    return awaitingFill;
  }

  @Override
  public void setAwaitingFill(final boolean awaitingFill) {
    this.awaitingFill = awaitingFill;
  }

  /**
   * Gives an index a load has just built from its file the name it answered to when the schema was saved: the name of the file it
   * had before a rebuild in place gave it a new one. Only an instance still named after its file, as for an LSM index.
   */
  public void restoreLogicalName(final String logicalName) {
    if (!name.equals(bucket.getName()))
      throw new IllegalStateException(
          "Cannot restore the name '" + logicalName + "' on index '" + name + "': it no longer answers to its file name");
    this.name = logicalName;
  }

  // ─── REBUILD IN PLACE ────────────────────────────────────

  /**
   * Creates, in the caller's transaction, an empty file in the current layout to rebuild this index into: named
   * {@code shadowName}, with the key types, uniqueness and null strategy of this index and the page size a new file of it gets
   * ({@link #getPageSizeForNewFile()}), so a rebuild is also how an index in a legacy layout moves to the current one. The file is
   * registered as a file of the database and in no schema entry: until {@link #replaceBucket} it is an orphan the next open drops.
   */
  public HashIndexBucket createShadowBucket(final String shadowName) {
    checkIsValid();
    final DatabaseInternal database = getDatabase();
    try {
      final HashIndexBucket shadow = new HashIndexBucket(this, database, shadowName, isUnique(),
          database.getDatabasePath() + File.separator + shadowName, ComponentFile.MODE.READ_WRITE, bucket.keyTypes,
          getPageSizeForNewFile(), bucket.nullStrategy, HashIndexBucket.CURRENT_VERSION);
      database.getSchema().getEmbedded().registerFile(shadow);
      return shadow;
    } catch (final IOException e) {
      throw new IndexException("Cannot create the file to rebuild hash index '" + name + "' into", e);
    }
  }

  /**
   * Writes into {@code shadow}, in the caller's transaction, the entry a write of this index stores for {@code keys}, the indexed
   * values of the record {@code rid}: the same key conversion and null strategy, and a key another record of the shadow holds is
   * refused on a UNIQUE index as a commit refuses it. Always under the canonical key, even for an index that still holds legacy keys
   * (issue #14794): the shadow is the file it holds once {@link #replaceBucket} made its keys canonical.
   */
  public void putIntoShadow(final HashIndexBucket shadow, final Object[] keys, final RID rid) {
    checkForNulls(keys);
    final Object[] convertedKeys = convertStoredKeys(keys, true, rid);
    final boolean nullKey = LSMTreeIndexAbstract.isKeyNull(convertedKeys);
    if (nullKey && bucket.nullStrategy == LSMTreeIndexAbstract.NULL_STRATEGY.SKIP)
      return;
    try {
      if (isUnique() && !nullKey) {
        final List<RID> holders = shadow.get(convertedKeys, 1);
        if (!holders.isEmpty()) {
          if (holders.getFirst().equals(rid))
            return;
          throw new DuplicatedKeyException(name, Arrays.toString(keys), holders.getFirst());
        }
      }
      shadow.put(convertedKeys, rid);
    } catch (final IOException e) {
      throw new IndexException("Error on rebuilding hash index '" + name + "'", e);
    }
  }

  /**
   * Swaps {@code newBucket}, filled by a rebuild in place, in for the current file of this index, which keeps its object and its
   * name. The caller holds the commit locks of the current file and of the indexed bucket, so no transaction writes either.
   * <p>
   * The commit point is the schema save: until then a crash reopens on the previous file (the new one is an orphan the next open
   * drops), after it on the new one, whose schema entry carries the name of this index as its logical name, and the previous file
   * is the orphan. The previous file is dropped last, while its lock is still held: a commit that locked it meanwhile finds it gone
   * and is sent to the new file by the migration recorded here.
   */
  public void replaceBucket(final HashIndexBucket newBucket) {
    checkIsValid();
    final DatabaseInternal database = getDatabase();
    // the new pages are on disk before the schema names the file
    database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database);

    final Consumer<SwapPhase> swapHook = SWAP_TEST_HOOK.get();
    if (swapHook != null)
      swapHook.accept(SwapPhase.BEFORE_SWAP);

    final HashIndexBucket previous = bucket;
    final boolean previousCanonicalKeys = canonicalKeys;
    // the new file holds every entry under its canonical key (putIntoShadow): the keys are converted so from now on, and the save that
    // names the new file carries the marker (issue #14794)
    lock.executeInWriteLock(() -> {
      bucket = newBucket;
      canonicalKeys = true;
      return null;
    });
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    schema.setMigratedFileId(previous.getFileId(), newBucket.getFileId(), false);
    try {
      schema.saveConfigurationOrThrow();
    } catch (final IOException e) {
      // The schema on disk still names the previous file: the index goes back to it before any commit can write the new one (the
      // caller still holds the commit locks), so what a restart reopens is what the index holds. The caller drops the new file
      lock.executeInWriteLock(() -> {
        bucket = previous;
        canonicalKeys = previousCanonicalKeys;
        return null;
      });
      schema.removeMigratedFileId(previous.getFileId(), newBucket.getFileId());
      throw new IndexException("Cannot rebuild hash index '" + name + "' in place: the schema naming its new file could not be saved",
          e);
    }
    if (!previousCanonicalKeys)
      canonicalKeysChangePending = true;

    if (swapHook != null)
      swapHook.accept(SwapPhase.AFTER_SWAP);

    try {
      previous.drop();
    } catch (final IOException e) {
      // the index is complete on its new file: the previous one is an orphan the next open drops
      LogManager.instance().log(this, Level.WARNING, "Cannot drop the previous file '%s' of hash index '%s'", e, previous.getName(),
          name);
    }
  }

  /** Drops a file {@link #createShadowBucket} created, when the rebuild that filled it did not complete. */
  public void dropShadowBucket(final HashIndexBucket shadow) {
    final DatabaseInternal database = getDatabase();
    try {
      database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database);
      shadow.drop();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot drop the file '%s' of an interrupted rebuild of hash index '%s'", e,
          shadow.getName(), name);
    }
  }

  /** Test seam, package-private: see {@link #replaceBucket}. Per thread; a caller sharing its JVM removes it (null) in a finally. */
  static void setSwapTestHook(final Consumer<SwapPhase> hook) {
    if (hook == null)
      SWAP_TEST_HOOK.remove();
    else
      SWAP_TEST_HOOK.set(hook);
  }

  @Override
  public boolean isValid() {
    return valid && !bucket.isMetadataPageMissing();
  }

  @Override
  public boolean isContentMissing() {
    return bucket.isMetadataPageMissing();
  }

  /**
   * Whether the load found no metadata page in the file of this index and the page is there now: the WAL replay of a crashed database
   * wrote it, and the schema has to be loaded again for the index to be served (issue #16249).
   */
  public boolean isMetadataPageCompletedSinceLoad() throws IOException {
    return bucket.isMetadataPageMissing() && bucket.isMetadataPageWritten();
  }

  @Override
  public boolean scheduleCompaction() {
    return false; // no compaction needed
  }

  @Override
  public String getMostRecentFileName() {
    return bucket.getName();
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = new JSONObject();
    json.put("type", getType());
    // never getBucketById(): an orphan whose bucket association was lost must still serialize (issue #11569)
    json.put("bucket", IndexInternal.bucketNameForJSON(getDatabase().getSchema(), getAssociatedBucketId(), getName()));
    json.put("properties", getPropertyNames());
    json.put("nullStrategy", getNullStrategy());
    json.put("unique", isUnique());
    if (metadata.hasAnyCaseInsensitive())
      json.put("collations", metadata.collations);
    if (canonicalKeys) {
      json.put(LSMTreeIndex.CANONICAL_KEYS, true);
      if (getTypeName() != null && LSMTreeIndexAbstract.hasTextKeyOfTypedProperty(getDatabase().getSchema().getTypeOrNull(getTypeName()),
          getPropertyNames(), getBinaryKeyTypes()))
        json.put(LSMTreeIndex.CANONICAL_DECLARED_KEYS, true);
    }
    subMillisKeys.save(json, getBinaryKeyTypes());
    return json;
  }

  @Override
  public IndexInternal getAssociatedIndex() {
    if (typeIndex != null)
      return typeIndex.getAssociatedIndex();
    return null;
  }

  @Override
  public void updateTypeName(final String newTypeName) {
    final String oldTypeName = metadata.typeName;
    if (bucket != null) {
      try {
        // Rename through the component so the component name and the FileManager map follow the file. A null result
        // means the index sits on a bucket attached with addBucket(), whose name does not follow the type name.
        final String newComponentName = LocalSchema.rebaseComponentName(bucket.getName(), oldTypeName, newTypeName,
            getDatabase().getSchema().getEncoding());
        if (newComponentName != null)
          bucket.rename(newComponentName);
      } catch (final IOException e) {
        // SchemaException, matching LSMTreeIndex.updateTypeName(): this runs inside LocalDocumentType.rename(),
        // whose rollback catches IOException and SchemaException. An IndexException (a sibling, not a subclass)
        // would escape that rollback and leave the renamed files behind an unsaved schema.
        throw new SchemaException("Error on renaming index file for hash index '" + name + "'", e);
      }
    }
    // Only once the file actually moved: on failure the caller reverts the type to its old name, and metadata
    // already pointing at the new one would leave the index disagreeing with both the type and the file.
    metadata.typeName = newTypeName;
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, metadata.associatedBucketId, metadata.typeName, metadata.propertyNames);
  }

  @Override
  public boolean equals(final Object obj) {
    if (obj == this)
      return true;

    if (!(obj instanceof HashIndex other))
      return false;

    if (!BinaryComparator.equalsString(name, other.name))
      return false;

    if (!BinaryComparator.equalsString(metadata.typeName, other.metadata.typeName))
      return false;

    if (metadata.associatedBucketId != other.metadata.associatedBucketId)
      return false;

    return metadata.propertyNames.equals(other.metadata.propertyNames);
  }

  @Override
  public String toString() {
    return name;
  }

  // ─── INTERNAL HELPERS ────────────────────────────────────

  /**
   * The single funnel every put/get/remove passes its key through, and therefore the one place where a key can be
   * made to mean the same thing on the write side and on the lookup side.
   * <p>
   * The hash index settles key identity on BYTES - {@code HashIndexBucket} serializes the key, hashes those bytes to
   * route it, and compares them raw to decide whether an entry matches - so every value type whose serialized form
   * draws a distinction {@link BinaryComparator} does not has to be canonicalized here, or the two spellings of one
   * key land in different slots: a lookup for one cannot find the other, and a UNIQUE index does not see the
   * collision. That is the whole of {@link BinaryComparator#canonicalizeForByteEquality}, shared with the LSM index,
   * which needs the same rule for its bloom filter (issue #7767; DECIMAL is the type it exists for, since
   * {@link Type#convert} coerces the CLASS but preserves the SCALE).
   * <p>
   * Applied to the STORED key and not only to the hash, unlike the LSM index: here the bytes on the page ARE the
   * equality test. An index created before this was applied therefore has to be rebuilt to answer for both
   * spellings - and the rebuild surfaces whatever duplicates the constraint had been letting through.
   * <p>
   * A floating point number or a list on a STRING key of a property whose values keep their own types is converted to the canonical
   * key the LSM_TREE index gives it ({@link LSMTreeIndexAbstract#convertKey}): 2.0 is stored under "2" (issue #14794). Unlike the rule
   * above, this one is not applied to an index a build before #14794 wrote, which stored such a key under its Java text ("2.0"): while
   * {@link #canonicalKeys} is false the index keeps converting its keys as that build did ({@link #legacyConvertKey}), so its writes,
   * lookups, removals and uniqueness check agree with what it holds, until a REBUILD INDEX writes every entry under its canonical key.
   */
  private Object[] convertKeys(final Object[] keys) {
    return convertKeys(keys, canonicalKeys);
  }

  private Object[] convertKeys(final Object[] keys, final boolean canonical) {
    if (keys != null) {
      if (bucket.isMetadataPageMissing())
        throw new IndexException("Hash index '" + name + "' has no metadata page, it was lost in a crash: rebuild the index with "
            + "'REBUILD INDEX', or drop it and create it again");
      final byte[] keyTypes = bucket.declaredKeyTypes;
      final IndexMetadata meta = metadata;
      final Object[] convertedKeys = new Object[keys.length];
      for (int i = 0; i < keys.length; ++i) {
        if (keys[i] == null)
          continue;
        // convertIndexKeyOrNull(), not convert(): the twin of LSMTreeIndexAbstract#convertKeysToDeclaredTypes and
        // for the same reason. The keys reaching here are whatever the records hold, and on a schemaless property
        // that can include a date the type this index settled on cannot read. Such a row indexes under a null key
        // and the build carries on; refusing it would make one heterogeneous record fail CREATE INDEX outright -
        // and, since build() rethrows, would also fail an ordinary INSERT that used to index a null key and
        // continue (issue #8090, which made convert() itself strict). Every other mismatch still fails the build.
        // The same conversion as the LSM_TREE index: on a STRING key of a property whose values keep their own types, 2 and
        // 2.0 are one key (issue #14794)
        final Object converted = canonical ?
            LSMTreeIndexAbstract.convertKey(getDatabase(), keys[i], keyTypes[i], meta.typeName, meta.propertyNames, i) :
            legacyConvertKey(keys[i], keyTypes[i], meta, i);
        convertedKeys[i] = BinaryComparator.canonicalizeForByteEquality(subMillisKeys.toStoredKey(converted, keyTypes[i], this));

        // Fold CI-collated String components the same way LSMTreeIndexAbstract#convertKeysToDeclaredTypes does, so
        // writes and lookups agree on the same key: HashIndexBucket has no collation concept of its own (#7766).
        if (convertedKeys[i] instanceof String string && caseInsensitiveKeys != null && i < caseInsensitiveKeys.length
            && caseInsensitiveKeys[i])
          convertedKeys[i] = string.toLowerCase(Locale.ROOT);
      }
      return convertedKeys;
    }
    return null;
  }

  /**
   * The keys of a put or a remove, dates and date-times cut to what the key type stores. A manual index is given them uncut, and the
   * commit looks them up to check uniqueness, where a finer value equals no key.
   */
  @Override
  public Object[] convertWrittenKeys(final Object[] keys) {
    return cutToKeyTypes(convertKeys(keys));
  }

  /** Cuts, in place, the dates and the date-times of converted keys to the unit in which the key types are stored. */
  private Object[] cutToKeyTypes(final Object[] convertedKeys) {
    final byte[] keyTypes = bucket.declaredKeyTypes;
    if (convertedKeys != null)
      for (int i = 0; i < convertedKeys.length && i < keyTypes.length; ++i)
        if (keyTypes[i] == BinaryTypes.TYPE_DATE)
          convertedKeys[i] = LSMTreeIndexAbstract.toWrittenKey(convertedKeys[i], keyTypes[i]);
        else if (isFinerThanKey(convertedKeys[i], keyTypes[i])) {
          final int nanos = DateUtils.getNanos(convertedKeys[i]);
          convertedKeys[i] = ((Temporal) convertedKeys[i]).with(ChronoField.NANO_OF_SECOND, nanos - nanos % unitInNanos(keyTypes[i]));
        }
    return convertedKeys;
  }

  /**
   * The keys under which this index holds the stored record {@code rid}, to look them up. The values of a record written before its
   * property was declared can be finer than the key type, and a lookup of those finds nothing.
   */
  public Object[] convertStoredKeys(final Object[] keys, final RID rid) {
    return convertStoredKeys(keys, canonicalKeys, rid);
  }

  /** The keys of the stored record {@code rid} as a build writes them: a value the key type cannot read is refused naming the record. */
  private Object[] convertStoredKeys(final Object[] keys, final boolean canonical, final RID rid) {
    try {
      return cutToKeyTypes(convertKeys(keys, canonical));
    } catch (final IllegalArgumentException e) {
      // the conversion to the key type (Type#convert) raises it for a value it cannot read and for nothing else
      throw IndexInternal.unreadableStoredKey(this, rid, e);
    }
  }

  @Override
  public Object[] convertLookupKeys(final Object[] keys) {
    return convertKeys(keys);
  }

  /**
   * One key converted as a build before #14794 did, for an index such a build wrote. The first time it differs from the canonical key, a
   * warning says the index answers 2 and 2.0 apart until it is rebuilt; after that the check is not made again.
   */
  private Object legacyConvertKey(final Object key, final byte keyType, final IndexMetadata meta, final int keyIndex) {
    final Object converted = LSMTreeIndexAbstract.convertToKeyType(getDatabase(), key, keyType);
    if (!legacyKeysWarned && keyType == BinaryTypes.TYPE_STRING && (key instanceof Double || key instanceof Float
        || key instanceof BigDecimal || key instanceof Collection || key.getClass().isArray()) && !Objects.equals(converted,
        LSMTreeIndexAbstract.convertKey(getDatabase(), key, keyType, meta.typeName, meta.propertyNames, keyIndex))) {
      legacyKeysWarned = true;
      // one warning for the type index, not one per bucket index: the siblings are told it was logged
      final TypeIndex owner = typeIndex;
      if (owner != null)
        for (final IndexInternal sibling : owner.getIndexesOnBuckets())
          if (sibling instanceof HashIndex hashSibling)
            hashSibling.legacyKeysWarned = true;
      LogManager.instance().log(this, Level.WARNING,
          "Hash index '%s' was written by an older version, which keyed a floating point number or a list of a property whose values "
              + "keep their own types apart from the same integer number (2.0 apart from 2): run REBUILD INDEX `%s` to key them as one",
          name, owner != null ? owner.getName() : name);
    }
    return converted;
  }

  /**
   * Whether every component of a lookup key, converted already by {@link #convertKeys}, was read as a key of the index (issue #10541);
   * a null component is not asked about. A number no integral key equals is no key either: the conversion truncated it, 5.9 read as 5
   * (issue #14393). Neither is a date or a date-time finer than the key type, whose hash is that of the bytes, which cut it.
   */
  private boolean areReadAsKeys(final Object[] keys, final Object[] convertedKeys) {
    if (keys == null || convertedKeys == null)
      return true;

    final byte[] keyTypes = bucket.declaredKeyTypes;
    if (IntegralKeyBound.hasInexactNumberItem(keyTypes, keys))
      return false;
    for (int i = 0; i < keys.length && i < convertedKeys.length && i < keyTypes.length; ++i)
      if (!Type.isReadAsIndexKey(keys[i], convertedKeys[i], keyTypes[i]) || isFinerThanKey(convertedKeys[i], keyTypes[i]))
        return false;
    return true;
  }

  /** Whether a converted key has digits below the unit in which a key of the type is stored, so no stored key equals it. */
  private static boolean isFinerThanKey(final Object key, final byte keyType) {
    if (keyType == BinaryTypes.TYPE_DATE)
      return LSMTreeIndexAbstract.hasTimeOfDay(key);
    if (!(key instanceof LocalDateTime || key instanceof ZonedDateTime || key instanceof Instant))
      return false;
    return DateUtils.getNanos(key) % unitInNanos(keyType) != 0;
  }

  private static int unitInNanos(final byte keyType) {
    return switch (keyType) {
      case BinaryTypes.TYPE_DATETIME_SECOND -> 1_000_000_000;
      case BinaryTypes.TYPE_DATETIME -> 1_000_000;
      case BinaryTypes.TYPE_DATETIME_MICROS -> 1_000;
      default -> 1;
    };
  }

  private void checkIsValid() {
    if (!valid)
      throw new StaleIndexException("Hash index '" + name + "' is not valid. Probably has been dropped or rebuilt");
  }

  DatabaseInternal getDatabase() {
    return bucket.getDatabase();
  }
}
