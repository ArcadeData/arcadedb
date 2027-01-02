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
package com.arcadedb.index;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.IndexCursorCollection;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.index.fulltext.LSMTreeFullTextIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeHierarchy;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.json.JSONObject;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * It represent an index on a type. It's backed by one or multiple underlying indexes, one per bucket. By using multiple buckets, the read/write operation can
 * work concurrently and lock-free.
 *
 * @author Luca Garulli
 */
public class TypeIndex implements RangeIndex, IndexInternal {
  // Assigned only by rename(), which re-keys the schema's index map in the same step (issue #10751). The rename runs under the
  // schema change of the type rename, and a query reads the name without a lock: volatile so it sees the new name once it is set
  private volatile String           logicName;
  // A name the user chose (CREATE INDEX <name> ON ...): it is not derived from the type, so a type rename leaves it alone
  private final    boolean          manualName;
  // Copy-on-write: a query plans and reads while DDL on the same type adds, removes or clears sub-indexes
  private final List<IndexInternal> indexesOnBuckets = new CopyOnWriteArrayList<>();
  private final DocumentType        type;
  private volatile boolean          valid            = true;
  // Raised by drop() before it takes the first sub-index away, while valid is still true: a reader can tell that what it read
  // through the index may be missing the sub-indexes already gone (#9651)
  private volatile boolean          dropping         = false;
  // Moved around every change of indexesOnBuckets, odd while one is under way: what getForQuery() checks before and after a
  // read to know nobody changed the sub-indexes under it, without copying the list on a hot path (#9811). The changes come from
  // DDL, which runs under the schema's write lock, so one writer at a time; the before/after comparison alone would still catch
  // overlapping writers, only the "odd means under way" shortcut relies on there being one
  private final AtomicLong          subIndexChanges  = new AtomicLong();
  // moved by refreshCompleteness(): an awaitingFill flip does not move subIndexChanges, so a refresh racing a reader's store
  // would otherwise be lost and the reader's stale answer cached
  private final AtomicLong          completenessEpoch = new AtomicLong();
  private       IndexInternal       associatedIndex;
  private       IndexMetadata       metadata;
  // The last answer of isComplete(), with what it was computed on: the type's bucket list (replaced, never mutated, on every
  // change) and the sub-index change counter. Asked by isValid() and by isReadyForQueries(), which the planners call per candidate
  // index (#11303)
  private volatile Completeness     completeness;

  private record Completeness(List<Bucket> buckets, long subIndexChanges, boolean complete) {
  }

  // #8153: CACHED BY keyedCursor(), SEE THERE
  private BinaryComparator comparator;

  public TypeIndex(final String logicName, final DocumentType type) {
    this(logicName, type, false);
  }

  /**
   * @param manualName whether {@code logicName} is a name the user chose rather than the one derived from the type and its properties
   */
  public TypeIndex(final String logicName, final DocumentType type, final boolean manualName) {
    this.logicName = logicName;
    this.type = type;
    this.manualName = manualName;
  }

  /** Whether this index answers to a name the user chose, which a rename of its type does not touch. */
  public boolean hasManualName() {
    return manualName;
  }

  @Override
  public long countEntries() {
    checkIsValid();
    long total = 0;
    for (final IndexInternal index : indexesOnBuckets)
      total += index.countEntries();
    return total;
  }

  @Override
  public IndexCursor iterator(final boolean ascendingOrder) {
    checkIsReadable();
    if (!supportsOrderedIterations())
      throw new UnsupportedOperationException("Index '" + getName() + "' does not support ordered iterations");

    return new MultiIndexCursor(subIndexesToRead(), ascendingOrder, -1);
  }

  @Override
  public IndexCursor iterator(final boolean ascendingOrder, final Object[] fromKeys, final boolean inclusive) {
    checkIsReadable();
    if (!supportsOrderedIterations())
      throw new UnsupportedOperationException("Index '" + getName() + "' does not support ordered iterations");

    return new MultiIndexCursor(subIndexesToRead(), fromKeys, ascendingOrder, inclusive, -1);
  }

  /**
   * The sub-indexes a cursor reads, as one snapshot. The live list is copy-on-write, so a loop over it already walks a snapshot,
   * but a cursor that asked the list again afterwards (for its first element's key types) read it as a concurrent drop left it:
   * emptied, which raised a {@link NoSuchElementException} that a Gremlin traversal takes for the end of the stream,
   * answering an empty result as a success (#9651). An index with no sub-index left is being dropped, and says so the way
   * every reader already expects.
   */
  private List<IndexInternal> subIndexesToRead() {
    final List<IndexInternal> snapshot = List.copyOf(indexesOnBuckets);
    if (snapshot.isEmpty())
      throw new StaleIndexException("Index '" + getName() + "' is not valid. Probably has been drop or rebuilt");
    return snapshot;
  }

  @Override
  public IndexCursor range(final boolean ascending, final Object[] beginKeys, final boolean beginKeysInclusive,
      final Object[] endKeys, final boolean endKeysInclusive) {
    checkIsReadable();
    if (!supportsOrderedIterations())
      throw new UnsupportedOperationException("Index '" + getName() + "' does not support ordered iterations");

    final List<IndexInternal> subIndexes = subIndexesToRead();
    final List<IndexCursor> cursors = new ArrayList<>(subIndexes.size());
    try {
      for (final Index index : subIndexes)
        cursors.add(((RangeIndex) index).range(ascending, beginKeys, beginKeysInclusive, endKeys, endKeysInclusive));

      return new MultiIndexCursor(cursors, -1, ascending);
    } catch (final RuntimeException e) {
      // #5662: nothing owns the per-bucket cursors until the MultiIndexCursor is built, so a failure partway through
      // would abandon the ones already opened. The null guard matters: MultiIndexCursor keeps THIS list rather than
      // copying it, and a constructor that fails has already closed the children and nulled their slots - without the
      // guard the cleanup would throw a NullPointerException over the exception that is being propagated.
      for (final IndexCursor cursor : cursors)
        if (cursor != null)
          cursor.close();
      throw e;
    }
  }

  /** The sum of what the index of each bucket estimates, or -1 when one of them cannot tell. */
  @Override
  public long estimateRange(final Object[] lowerKeys, final boolean lowerInclusive, final Object[] upperKeys,
      final boolean upperInclusive) {
    checkIsReadable();
    long total = 0L;
    for (final Index index : subIndexesToRead()) {
      final long entries = index instanceof RangeIndex rangeIndex ?
          rangeIndex.estimateRange(lowerKeys, lowerInclusive, upperKeys, upperInclusive) : -1L;
      if (entries < 0)
        return -1L;
      total += entries;
    }
    return total;
  }

  /**
   * {@link #get(Object[])} for a reader that answers a client with what it finds - a protocol's key lookup, a query - rather
   * than for index maintenance (issue #9811). It answers only a lookup that read the whole index, and raises the
   * {@link IndexException} every guarded reader already treats as "read again" ({@link #isStaleRead}) otherwise:
   * <ul>
   * <li>before the read, an index not {@link #isReadyForQueries() ready}: one being created or rebuilt holds the entries of
   * the buckets built so far only, one being dropped is losing its sub-indexes;</li>
   * <li>after the read, an index that is no longer the one it read (dropped, or its sub-indexes changed): a drop takes the sub-indexes
   * away one at a time while the index still answers as valid, so a lookup in that window comes back short - empty, for a
   * key that exists - without any error;</li>
   * <li>during the read, the page manager's "File with id n was not found" of a sub-index a drop deleted under it.</li>
   * </ul>
   * {@link #get(Object[])} itself stays raw: the uniqueness check at commit reads through it, and a commit must not fail
   * because an index it does not even need any more is being dropped. The check after the read is sound because every arm of
   * {@code get} collects its entries before it returns. It costs two reads of a counter, and no copy of the sub-index list.
   * <p>
   * A number past 2^53 the index of an undeclared property holds under two texts is looked up under both ({@link EqualNumberKeys},
   * issue #16311).
   */
  public IndexCursor getForQuery(final Object[] keys) {
    final List<Object[]> equalKeys = equalNumberKeys(keys);
    return equalKeys == null ? getOneKeyForQuery(keys) : unionOf(equalKeys, this::getOneKeyForQuery);
  }

  /** The keys {@code keys} is to be looked up under, or null when it is the only one: see {@link EqualNumberKeys#of}. */
  public List<Object[]> equalNumberKeys(final Object[] keys) {
    return EqualNumberKeys.of((DatabaseInternal) type.getSchema().getEmbedded().getDatabase(), this, keys);
  }

  /** Whether a lookup of {@code keys} can find, under one text, records of other numbers, see {@link #numbersOf}. */
  public boolean mayFindOtherNumbers(final Object[] keys) {
    return keys != null && EqualNumberKeys.mayFindOtherNumbers((DatabaseInternal) type.getSchema().getEmbedded().getDatabase(), this, keys);
  }

  /**
   * Whether the record a lookup of {@code keys} found holds the large numbers of it, compared by {@code equality} (the value of the record
   * first), or others with the same text (issue #16338).
   */
  public EqualNumberKeys.SoughtNumbers numbersOf(final RID rid, final Object[] keys, final BiPredicate<Object, Object> equality) {
    return EqualNumberKeys.numbersOf((DatabaseInternal) type.getSchema().getEmbedded().getDatabase(), this, rid, keys, equality);
  }

  /**
   * Whether two equal numbers can be under two keys of this index, an integer past 2^53 and the FLOAT holding the same number: only when
   * it keys a property nothing declares (issue #16337).
   */
  public boolean mayHoldEqualNumbersApart() {
    return EqualNumberKeys.hasUndeclaredKeys((DatabaseInternal) type.getSchema().getEmbedded().getDatabase(), this);
  }

  /**
   * The keys a number equal to one of {@code storedKey}, a key as this index stores it, can be under besides that one, or null when there
   * is none (issue #16337): what a uniqueness check reads next to the key itself. A holder found under one of them holds the same value
   * only when {@link #holdEqualNumbers} says so.
   */
  public List<Object[]> equalNumberStoredKeys(final Object[] storedKey) {
    return EqualNumberKeys.ofStored((DatabaseInternal) type.getSchema().getEmbedded().getDatabase(), this, storedKey);
  }

  /** Whether the records hold equal numbers under the two stored keys, the second one of {@link #equalNumberStoredKeys} of the first. */
  public boolean holdEqualNumbers(final RID rid1, final Object[] storedKey1, final RID rid2, final Object[] storedKey2) {
    return EqualNumberKeys.holdEqualNumbers((DatabaseInternal) type.getSchema().getEmbedded().getDatabase(), this, rid1, storedKey1, rid2,
        storedKey2);
  }

  /**
   * The first record, other than {@code rid}, that holds in this index a number equal to one {@code rid} holds under {@code storedKey},
   * under another key than that one; null when there is none. {@code storedKey} may still hold the numbers of the record.
   */
  public RID findHolderOfEqualNumber(final RID rid, final Object[] storedKey) {
    final Object[] stored = EqualNumberKeys.storedKeyOf(storedKey);
    final List<Object[]> otherKeys = equalNumberStoredKeys(stored);
    if (otherKeys == null)
      return null;
    for (int i = 0; i < otherKeys.size(); i++) {
      final Object[] otherKey = otherKeys.get(i);
      try (final IndexCursor found = get(otherKey, -1)) {
        while (found.hasNext()) {
          final Identifiable next = found.next();
          if (next != null && !next.getIdentity().equals(rid) && EqualNumberKeys.holdEqualNumbersInOneCommit(
              (DatabaseInternal) type.getSchema().getEmbedded().getDatabase(), this, rid, stored, next.getIdentity(), otherKey))
            return next.getIdentity();
        }
      }
    }
    return null;
  }

  /** The entries of every key, each record once: a list indexed {@code BY ITEM} can hold both spellings of one number. */
  private static IndexCursor unionOf(final List<Object[]> keys, final Function<Object[], IndexCursor> reader) {
    final List<IndexCursor> cursors = new ArrayList<>(keys.size());
    try {
      for (int i = 0; i < keys.size(); i++)
        cursors.add(reader.apply(keys.get(i)));
    } catch (final RuntimeException e) {
      for (final IndexCursor cursor : cursors)
        cursor.close();
      throw e;
    }
    return new MultiIndexCursor(cursors, -1, true, false, true);
  }

  /** {@link #getForQuery} for the key as it is, under one text. */
  IndexCursor getOneKeyForQuery(final Object[] keys) {
    final long changesBefore = changesBeforeQuery();
    final IndexCursor cursor;
    try {
      cursor = get(keys);
    } catch (final IndexException e) {
      throw e;
    } catch (final RuntimeException e) {
      if (isStaleRead(this, e))
        throw new StaleIndexException("Index '" + getName() + "' was dropped or rebuilt while it was read", e);
      throw e;
    }

    if (!valid || dropping || subIndexChanges.get() != changesBefore) {
      cursor.close();
      throw new StaleIndexException("Index '" + getName() + "' was dropped or rebuilt while it was read");
    }
    return cursor;
  }

  /**
   * Whether a read of the entries whose first {@code boundColumns} key columns equal non-null values reaches every record that
   * holds them, and each of them once (issue #11576). Not when a column left unbound is indexed {@code BY ITEM}, {@code BY KEY}
   * or {@code BY VALUE}: a record has an entry per element there, and none for an empty or null collection. A null in an unbound
   * column is no hole: even an index that skips null keys drops a key only when every column of it is null (issue #8978), which
   * a non-null bound value rules out. A whole key is always answered by its lookup.
   */
  public boolean prefixReachesEveryRecord(final int boundColumns) {
    final List<String> names = getPropertyNames();
    for (int i = boundColumns; i < names.size(); i++)
      if (!Index.basePropertyName(names.get(i)).equals(names.get(i)))
        return false;
    return true;
  }

  /**
   * {@link #getForQuery} for the entries whose leading key columns equal {@code prefix}, a key shorter than the index's (issue
   * #11576): the range of the keys that start with it, so only an index that walks its keys in order answers it. A range cursor
   * reads lazily, so the entries are collected before the check after the read, which is what makes that check sound; at the
   * tail of a range whose remaining keys are all deleted the cursor answers null, which is not an entry.
   * <p>
   * Costs memory proportional to the entries of the prefix, one RID each: meant for a reader that needs every match anyway (a
   * MERGE holds them all to decide whether to create). A reader that can stop early streams {@link #range} instead.
   * <p>
   * A DOUBLE or FLOAT value of a DECIMAL column, or a FLOAT one of a DOUBLE column, reads the keys around it, since it is equal to
   * every key that narrows to it (issues #15849 and #15884): the entries are then a superset, and the caller compares the records.
   * {@code prefix} can be a whole key for that.
   */
  public IndexCursor prefixForQuery(final Object[] prefix) {
    final List<Object[]> equalKeys = equalNumberKeys(prefix);
    return equalKeys == null ? onePrefixForQuery(prefix) : unionOf(equalKeys, this::onePrefixForQuery);
  }

  /** {@link #prefixForQuery} for the prefix as it is, under one text. */
  IndexCursor onePrefixForQuery(final Object[] prefix) {
    final long changesBefore = changesBeforeQuery();
    final Type[] keyTypes = getKeyTypes();
    final boolean widened = FloatingKeyBound.hasLooseSlot(keyTypes, prefix);
    final Object[] from = widened ? FloatingKeyBound.widenedKey(keyTypes, prefix, false) : prefix;
    final Object[] to = widened ? FloatingKeyBound.widenedKey(keyTypes, prefix, true) : prefix;
    final List<IndexCursorEntry> entries = new ArrayList<>();
    try (final IndexCursor cursor = range(true, from, true, to, true)) {
      while (cursor.hasNext()) {
        final Identifiable entry = cursor.next();
        if (entry != null)
          entries.add(new IndexCursorEntry(prefix, entry, 1));
      }
    } catch (final IndexException e) {
      throw e;
    } catch (final RuntimeException e) {
      if (isStaleRead(this, e))
        throw new StaleIndexException("Index '" + getName() + "' was dropped or rebuilt while it was read", e);
      throw e;
    }

    if (!valid || dropping || subIndexChanges.get() != changesBefore)
      throw new StaleIndexException("Index '" + getName() + "' was dropped or rebuilt while it was read");
    return new TempIndexCursor(entries);
  }

  /**
   * {@link #range} for a reader that answers a client with what it finds, as {@link #getForQuery} is for a lookup (issue #14062).
   * A range is streamed rather than collected, so the guard cannot wait for the end of the read: see {@link GuardedIndexCursor}.
   * An index not {@link #isReadyForQueries() ready} (being built, rebuilt or dropped) is refused before the read, and the cursor
   * raises the {@link StaleIndexException} as soon as the index it opened is no longer the one it reads, on the next call of the
   * consumer: a drop takes the sub-indexes away one at a time while the index still answers as valid, so an unguarded cursor goes
   * on without the entries of the ones already gone and ends early, with no error, where the consumer stops at the first
   * answer it likes (a {@code LIMIT}, a {@code max()}).
   * <p>
   * It costs three volatile reads per call of the cursor, and no copy of the sub-index list.
   * <p>
   * A range whose two ends are the same array is the equality on a prefix of the key, and reads what {@link #prefixForQuery} does for a
   * large number of an undeclared property (issue #16311).
   */
  public IndexCursor rangeForQuery(final boolean ascending, final Object[] beginKeys, final boolean beginKeysInclusive,
      final Object[] endKeys, final boolean endKeysInclusive) {
    if (beginKeys == endKeys && beginKeysInclusive && endKeysInclusive) {
      final List<Object[]> equalKeys = equalNumberKeys(beginKeys);
      if (equalKeys != null)
        return openForQuery(() -> unionOf(equalKeys, key -> range(ascending, key, true, key, true)));
    }
    return openForQuery(() -> range(ascending, beginKeys, beginKeysInclusive, endKeys, endKeysInclusive));
  }

  /** {@link #iterator(boolean)} guarded as {@link #rangeForQuery} is (issue #14062). */
  public IndexCursor iteratorForQuery(final boolean ascendingOrder) {
    return openForQuery(() -> iterator(ascendingOrder));
  }

  /** {@link #iterator(boolean, Object[], boolean)} guarded as {@link #rangeForQuery} is (issue #14062). */
  public IndexCursor iteratorForQuery(final boolean ascendingOrder, final Object[] fromKeys, final boolean inclusive) {
    return openForQuery(() -> iterator(ascendingOrder, fromKeys, inclusive));
  }

  /**
   * The value of the sub-index change counter a guarded read starts on, refusing an index that is not ready or is being changed.
   * Read BEFORE the readiness check: a sub-index taken away between the two would otherwise be read past, as the generation of an
   * index already missing it is the one every later check compares with, and the read would come back short with no error.
   */
  private long changesBeforeQuery() {
    final long changesBefore = subIndexChanges.get();
    if ((changesBefore & 1) != 0)
      throw new StaleIndexException("Index '" + getName() + "' is being changed by a concurrent DDL");
    if (!isReadyForQueries())
      throw new StaleIndexException("Index '" + getName() + "' is not ready for queries: it is being built, rebuilt or dropped,"
          + " or was created after this transaction wrote to its type");
    return changesBefore;
  }

  private IndexCursor openForQuery(final Supplier<IndexCursor> opener) {
    final long changesBefore = changesBeforeQuery();
    final GuardedIndexCursor guarded;
    try {
      guarded = new GuardedIndexCursor(this, opener.get(), changesBefore);
    } catch (final IndexException e) {
      throw e;
    } catch (final RuntimeException e) {
      if (isStaleRead(this, e))
        throw new StaleIndexException("Index '" + getName() + "' was dropped or rebuilt while it was read", e);
      throw e;
    }
    // what the sub-indexes were asked for may have been changed while they were opened
    guarded.verify();
    return guarded;
  }

  /**
   * Whether the index is still the one a read started on at {@code changes} of the sub-index change counter: valid, no drop under
   * way and no sub-index added or removed since. What {@link GuardedIndexCursor} asks before and after each step of a cursor.
   */
  boolean isStableSince(final long changes) {
    return valid && !dropping && subIndexChanges.get() == changes;
  }

  @Override
  public IndexCursor get(final Object[] keys) {
    checkIsReadable();

    // Check if this is a full-text index to preserve scores
    final IndexInternal first = firstOrNull();
    final boolean isFullText = first != null && first.getType() == Schema.INDEX_TYPE.FULL_TEXT;

    if (isFullText) {
      // A caller with no command context: the guard stops a terminated statement
      return getFullText(first, keys, -1, WorkGuard.forCommandDeadline(null));
    } else {
      // For non-full-text indexes, use the original implementation
      Set<Identifiable> result = null;

      // #14553: a duplicate of a committed key stays pending until the uniqueness check of the commit, so while the transaction
      // has added an entry of this key the key can have more than one record. Every other key keeps the single-entry lookup
      final boolean mayHoldPendingDuplicate = isUnique() && holdsPendingAddition(keys);
      for (final Index index : getIndexesByKeys(keys)) {
        // an all-null key is exempt from uniqueness, so a unique index holds an entry per record that has it (issue #9237)
        final boolean unique = index.isUnique() && !LSMTreeIndexAbstract.isKeyNull(keys) && !mayHoldPendingDuplicate;

        // #5662: try-with-resources - the unique branch returns from inside the loop, abandoning the cursor partway
        try (final IndexCursor cursor = index.get(keys, unique ? 1 : -1)) {
          while (cursor.hasNext()) {
            if (unique) {
              result = Set.of(cursor.next());
              return keyedCursor(result, keys);
            }

            if (result == null)
              result = new HashSet<>();
            result.add(cursor.next());
          }
        }
      }
      return keyedCursor(result != null ? result : Collections.emptyList(), keys);
    }
  }

  /**
   * Whether the transaction of the current thread has added, and not committed yet, an entry of {@code keys} to one of the bucket
   * indexes (issue #14553): only such a key can have a second holder before the uniqueness check of the commit. A pending removal
   * adds no holder. Costs nothing beyond the thread-local lookup of the transaction while it holds no entry for this index.
   */
  private boolean holdsPendingAddition(final Object[] keys) {
    final TransactionContext tx = ((DatabaseInternal) type.getSchema().getEmbedded().getDatabase()).getTransactionIfExists();
    if (tx == null || !tx.isActive())
      return false;
    final TransactionIndexContext changes = tx.getIndexChanges();
    if (changes.isEmpty())
      return false;
    for (final IndexInternal index : indexesOnBuckets) {
      final Map<TransactionIndexContext.ComparableKey, Map<TransactionIndexContext.IndexKey, TransactionIndexContext.IndexKey>> keysOfIndex =
          changes.getIndexKeys(index.getName());
      if (keysOfIndex == null || keysOfIndex.isEmpty())
        continue;

      final Object[] convertedKeys;
      try {
        // the pending entries are held under the keys as the bucket index converted them on put()
        convertedKeys = index.convertLookupKeys(keys);
      } catch (final IllegalArgumentException e) {
        // a key the declared type cannot read equals no indexed key, pending or not (issue #8888)
        return false;
      }
      // nor does a key of a kind the declared type cannot hold (issue #10541), which the key comparison of the map would cast
      final byte[] keyTypes = index.getBinaryKeyTypes();
      // nor a number no integral key equals, which the conversion truncated (issue #14393)
      if (IntegralKeyBound.hasInexactNumberItem(keyTypes, keys))
        return false;
      if (keys != null && convertedKeys != null && keyTypes != null)
        for (int i = 0; i < keys.length && i < convertedKeys.length && i < keyTypes.length; ++i)
          if (!Type.isReadAsIndexKey(keys[i], convertedKeys[i], keyTypes[i]))
            return false;

      final Map<TransactionIndexContext.IndexKey, TransactionIndexContext.IndexKey> entries = keysOfIndex.get(
          new TransactionIndexContext.ComparableKey(convertedKeys));
      if (entries != null)
        for (final TransactionIndexContext.IndexKey entry : entries.values())
          if (entry != null && entry.operation != TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE)
            return true;
    }
    return false;
  }

  /**
   * A probe for the uniqueness check of one commit, or null when the check must ask {@link #get(Object[], int)}: an index that is not
   * an LSM tree of this type, or one an LSM index of this type cannot probe ({@link LSMTreeIndex#newKeyProbe()}).
   */
  public KeyProbe newKeyProbe() {
    checkIsValid();
    final IndexInternal first = firstOrNull();
    if (first == null || first.getType() != Schema.INDEX_TYPE.LSM_TREE || isResultApproximate())
      return null;
    return new KeyProbe();
  }

  /**
   * Whether {@link #get(Object[], int)} answers a key with nothing, judged from the pages of the bucket indexes without building the
   * answer: true is a promise, false is "do not know, ask {@link #get(Object[], int)}". The bucket indexes of a key are probed one
   * after the other and the first that cannot say ends it. Each probes a snapshot of its pages taken at the first key it is asked
   * about ({@link LSMTreeIndex.KeyProbe}), so it must only be used for the keys of one commit, by the thread of that commit, while it
   * holds the file locks of the commit, and never after a write to the pages it probes (the dangling-entry repair of the check).
   */
  public final class KeyProbe {
    // a bucket index mapped to null cannot be probed (LSMTreeIndex.newKeyProbe() said so): asked once, not once per key
    private final Map<LSMTreeIndex, LSMTreeIndex.KeyProbe> probes = new IdentityHashMap<>();

    public boolean holdsNoEntryFor(final Object[] keys) {
      checkIsValid();
      for (final Index index : getIndexesByKeys(keys)) {
        if (!(index instanceof final LSMTreeIndex lsmIndex))
          return false;
        LSMTreeIndex.KeyProbe probe = probes.get(lsmIndex);
        if (probe == null) {
          if (probes.containsKey(lsmIndex))
            return false;
          probe = lsmIndex.newKeyProbe();
          probes.put(lsmIndex, probe);
          if (probe == null)
            return false;
        }
        if (!probe.holdsNoEntryFor(keys))
          return false;
      }
      return true;
    }
  }

  @Override
  public IndexCursor get(final Object[] keys, final int limit) {
    checkIsReadable();

    // Check if this is a full-text index to preserve scores
    final IndexInternal first = firstOrNull();
    final boolean isFullText = first != null && first.getType() == Schema.INDEX_TYPE.FULL_TEXT;

    if (isFullText) {
      // A caller with no command context: the guard stops a terminated statement
      return getFullText(first, keys, limit, WorkGuard.forCommandDeadline(null));
    } else {
      // For non-full-text indexes, use the original implementation.
      // An index whose results are APPROXIMATE (a spatial grid: a cell hit is a candidate, not a match) cannot have a
      // row limit applied to its output - truncating candidates before the caller's predicate re-checks them silently
      // drops rows that would have survived it. Such an index is asked for, and returns, everything.
      final int effectiveLimit = isResultApproximate() ? -1 : limit;
      if (effectiveLimit == 0)
        // THE LOOP BELOW ADDS AN ENTRY BEFORE IT CHECKS THE BOUND, AND A CHILD ASKED FOR 0 ROWS MAY STILL ANSWER ONE
        return keyedCursor(Collections.emptyList(), keys);

      Set<Identifiable> result = null;

      for (final Index index : getIndexesByKeys(keys)) {
        // #5662: try-with-resources - the limit returns from inside the loop, abandoning the cursor partway
        // ONLY THE ROWS STILL MISSING ARE ASKED OF THIS BUCKET: THE OLD size - limit WAS NEGATIVE, I.E. UNLIMITED
        try (final IndexCursor cursor = index.get(keys,
            effectiveLimit > -1 ? effectiveLimit - (result != null ? result.size() : 0) : -1)) {
          while (cursor.hasNext()) {
            if (result == null)
              result = effectiveLimit > -1 ? new HashSet<>(effectiveLimit) : new HashSet<>();

            result.add(cursor.next());

            if (effectiveLimit > -1 && result.size() >= effectiveLimit)
              return keyedCursor(result, keys);
          }
        }
      }
      return keyedCursor(result != null ? result : Collections.emptyList(), keys);
    }
  }

  /**
   * {@link #get(Object[], int)} stopping through {@code guard} when the statement it runs for is terminated or past its deadline.
   * <p>
   * A full-text lookup reads the postings of every word of the key, and answers only once it has them all, so a check between the
   * rows of the statement comes too late: the guard is checked inside that read. The other kinds of index answer a key from the
   * entries it names, as {@link #get(Object[], int)} does.
   */
  public IndexCursor get(final Object[] keys, final int limit, final WorkGuard guard) {
    checkIsReadable();

    final IndexInternal first = firstOrNull();
    if (first != null && first.getType() == Schema.INDEX_TYPE.FULL_TEXT)
      return getFullText(first, keys, limit, guard);

    return get(keys, limit);
  }

  /**
   * The lookup of a full-text index, over every bucket: collects the entries with their scores, ranked best first, and applies the
   * limit after the ranking.
   */
  private IndexCursor getFullText(final IndexInternal first, final Object[] keys, final int limit, final WorkGuard guard) {
    if (first instanceof final LSMTreeFullTextIndex fullTextIndex && fullTextIndex.isBM25())
      return FullTextSearch.searchSimple(this, keys, limit, guard);

    // For full-text indexes, collect entries with scores
    final List<IndexCursorEntry> entries = new ArrayList<>();
    int ticks = 0;

    for (final Index index : getIndexesByKeys(keys)) {
      guard.check();
      final int bucketLimit = limit > -1 ? limit - entries.size() : -1;
      // #5662: try-with-resources - the limit breaks out of the loop, abandoning the cursor partway
      try (final IndexCursor cursor = index instanceof final LSMTreeFullTextIndex fullTextIndex ?
          fullTextIndex.get(keys, bucketLimit, guard) :
          index.get(keys, bucketLimit)) {
        while (cursor.hasNext()) {
          guard.checkPeriodically(++ticks);
          final Identifiable record = cursor.next();
          final int score = cursor.getScore();
          entries.add(new IndexCursorEntry(keys, record, score));

          if (limit > -1 && entries.size() >= limit)
            break;
        }
      }
      if (limit > -1 && entries.size() >= limit)
        break;
    }

    // Sort by score descending
    if (entries.size() > 1) {
      guard.check();
      entries.sort((o1, o2) -> Integer.compare(o2.score, o1.score));
    }

    // Apply limit after sorting
    if (limit > -1 && entries.size() > limit)
      return new TempIndexCursor(entries.subList(0, limit));

    return new TempIndexCursor(entries);
  }

  /** The entries of the set, at most {@code limit} of them when the limit is set (-1 for none) */
  public static Set<IndexCursorEntry> cappedTo(final Set<IndexCursorEntry> entries, final int limit) {
    if (limit < 0 || entries.size() <= limit)
      return entries;
    final Set<IndexCursorEntry> capped = new HashSet<>(limit * 2);
    for (final IndexCursorEntry entry : entries) {
      if (capped.size() >= limit)
        break;
      capped.add(entry);
    }
    return capped;
  }

  /**
   * #8153: an equality lookup answers with the key it was asked for and the key types and comparator of this index, like
   * every range cursor over it, so a {@link MultiIndexCursor} merging both kinds can compare them.
   */
  private IndexCursor keyedCursor(final Collection<Identifiable> result, final Object[] keys) {
    final IndexInternal first = firstOrNull();
    if (first == null)
      return new IndexCursorCollection(result);
    BinaryComparator cmp = comparator;
    if (cmp == null)
      // RESOLVED ONCE: THE SERIALIZER, AND SO ITS COMPARATOR, LIVES AS LONG AS THE DATABASE. A RACE ONLY RESOLVES IT TWICE
      comparator = cmp = ((DatabaseInternal) type.getSchema().getEmbedded().getDatabase()).getSerializer().getComparator();
    return new IndexCursorCollection(result, keys, first.getBinaryKeyTypes(), cmp);
  }

  @Override
  public void put(final Object[] keys, final RID[] rid) {
    throw new UnsupportedOperationException("put");
  }

  @Override
  public void remove(final Object[] keys) {
    checkIsValid();
    for (final Index index : getIndexesByKeys(keys))
      index.remove(keys);
  }

  @Override
  public void remove(final Object[] keys, final Identifiable rid) {
    checkIsValid();
    for (final Index index : getIndexesByKeys(keys))
      index.remove(keys, rid);
  }

  @Override
  public boolean compact() throws IOException, InterruptedException {
    checkIsValid();
    boolean result = false;
    final IndexInternal[] subIndexes = getIndexesOnBuckets();
    int next = 0;
    try {
      for (; next < subIndexes.length; ++next)
        if (subIndexes[next].compact())
          result = true;
    } finally {
      // When a sub-index throws, the ones after it were reserved by scheduleCompaction() and are never reached: hand them back,
      // or each stays COMPACTION_SCHEDULED for good and refuses every later compaction and drop (issue #14504). The one that
      // threw is included: a compaction that started has already moved it on, which the release leaves alone, and an
      // implementation that does not hand its own reservation back when it throws would otherwise keep it for good
      releaseCompactionReservations(subIndexes, next, subIndexes.length);
    }
    return result;
  }

  @Override
  public boolean isCompacting() {
    checkIsValid();
    for (final IndexInternal index : indexesOnBuckets)
      if (index.isCompacting())
        return true;
    return false;
  }

  @Override
  public boolean scheduleCompaction() {
    checkIsValid();
    final IndexInternal[] subIndexes = getIndexesOnBuckets();
    int reserved = 0;
    try {
      while (reserved < subIndexes.length && subIndexes[reserved].scheduleCompaction())
        ++reserved;
    } finally {
      if (reserved < subIndexes.length)
        // One sub-index is busy (a rebuild, or a compaction of its own) or failed: the compaction of this type index does not
        // run, so nothing is going to release the sub-indexes reserved before it. Left COMPACTION_SCHEDULED they would never
        // compact again (scheduleCompaction() only moves AVAILABLE to COMPACTION_SCHEDULED) and every DROP INDEX of them would
        // be refused with a NeedRetryException until the database is reopened (issue #14504)
        releaseCompactionReservations(subIndexes, 0, reserved);
    }
    return reserved == subIndexes.length;
  }

  /**
   * Gives back the COMPACTION_SCHEDULED reservation of the sub-indexes in [from, to) whose compaction is not going to run. A
   * sub-index that already moved on (compaction in progress, finished, or unavailable) is left as it is.
   */
  private static void releaseCompactionReservations(final IndexInternal[] subIndexes, final int from, final int to) {
    final INDEX_STATUS[] reserved = { INDEX_STATUS.COMPACTION_SCHEDULED };
    for (int i = from; i < to; ++i)
      subIndexes[i].setStatus(reserved, INDEX_STATUS.AVAILABLE);
  }

  @Override
  public String getMostRecentFileName() {
    return getFirstUnderlyingIndex().getMostRecentFileName();
  }

  /** The database the index belongs to. */
  public DatabaseInternal getDatabase() {
    return (DatabaseInternal) type.getSchema().getEmbedded().getDatabase();
  }

  @Override
  public Schema.INDEX_TYPE getType() {
    checkIsValid();
    final IndexInternal first = firstOrNull();
    return first == null ? null : first.getType();
  }

  @Override
  public String getTypeName() {
    return type.getName();
  }

  /** The type this index belongs to. */
  public DocumentType getDocumentType() {
    return type;
  }

  @Override
  public List<String> getPropertyNames() {
    checkIsValid();
    return getFirstUnderlyingIndex().getPropertyNames();
  }

  @Override
  public void flush() {
    checkIsValid();
    for (final IndexInternal index : indexesOnBuckets)
      index.flush();
  }

  @Override
  public void close() {
    checkIsValid();
    for (final IndexInternal index : indexesOnBuckets)
      index.close();
  }

  @Override
  public JSONObject toJSON() {
    return getFirstUnderlyingIndex().toJSON();
  }

  @Override
  public String getUpgradeWarning() {
    // A definition-derived warning is the same on every bucket sub-index, but a PHYSICAL one - a key order that no
    // longer matches the comparator (#5802) - is raised per bucket, and asking only the first one would report a type
    // index healthy while another of its buckets needs a rebuild. The first answer found wins: they read alike, and
    // the remedy is one REBUILD INDEX over the whole logical index either way.
    for (final IndexInternal index : indexesOnBuckets) {
      final String warning = index.getUpgradeWarning();
      if (warning != null)
        return warning;
    }
    return null;
  }

  @Override
  public boolean isResultApproximate() {
    // Same definition across every bucket sub-index, so the first one answers for all of them.
    final IndexInternal first = firstOrNull();
    return first != null && first.isResultApproximate();
  }

  @Override
  public void drop() {
    if (!valid)
      // Already dropped. The schema's leaf-drop path (LocalSchema#dropIndex) auto-removes a wrapper
      // whose last bucket child has just been removed (#4179). When a caller still holds a reference
      // to a wrapper that has since been auto-removed and explicitly calls drop(), there is nothing
      // left to clean up - the underlying bucket indexes were already dropped through the leaf path.
      // Throwing here would surface a confusing "is not valid" error for an idempotent operation.
      return;

    // issue #10589: reached from the Java API as well as from LocalSchema#dropIndex, so the files of every sub-index are probed here
    // too, before the first one is dropped - a refusal from the Nth left the N-1 before it dropped and saved
    type.getSchema().getEmbedded().executeDroppingFiles("drop the index '" + getName() + "'", getFileIds(), () -> {
      dropSubIndexes();
      return null;
    });
  }

  private void dropSubIndexes() {
    dropping = true;
    final List<IndexInternal> acquired = new ArrayList<>(indexesOnBuckets.size());
    try {
      for (final IndexInternal index : new ArrayList<>(indexesOnBuckets))
        if (index.setStatus(new INDEX_STATUS[] { INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE }, INDEX_STATUS.UNAVAILABLE))
          acquired.add(index);
        else
          throw new NeedRetryException(
              "Cannot drop index '" + getName() + "' because one or more underlying files are not available");
    } catch (final RuntimeException | Error e) {
      // NOTHING WAS TAKEN AWAY: RESET THE ACQUIRED STATUSES AND THE FLAG, THE INDEX ANSWERS QUERIES AGAIN
      for (final IndexInternal i : acquired)
        i.setStatus(new INDEX_STATUS[] { INDEX_STATUS.UNAVAILABLE }, INDEX_STATUS.AVAILABLE);
      dropping = false;
      throw e;
    }

    // Order: sub-indexes dropped, then valid = false, then the list cleared. The wrapper must stay valid during the first step
    // (LocalSchema#dropIndex resolves and unregisters the wrapper through its sub-indexes), so until valid = false a reader
    // sees a valid wrapper with some sub-indexes missing: it usually gets an IndexException or a null type, which the callers
    // treat as "not a candidate". A query that already chose this index and reads it in that instant can miss the rows of the
    // sub-indexes already dropped: the index is going away, and that query was planned before the drop completed.
    // A failure from here on leaves `dropping` raised on purpose: some sub-indexes may be gone, and an index missing part of
    // its entries must not answer a query as if it were whole. The drop is retried, and only a completed one clears the
    // wrapper (valid = false)
    try {
      for (final Index index : new ArrayList<>(indexesOnBuckets))
        type.getSchema().dropIndex(index.getName());
    } catch (final RuntimeException | Error e) {
      LogManager.instance().log(this, Level.WARNING,
          "Drop of index '%s' failed after removing part of its sub-indexes: it stays unusable by queries until the drop is run again",
          e, getName());
      throw e;
    }

    valid = false;
    subIndexChanges.incrementAndGet();
    try {
      indexesOnBuckets.clear();
    } finally {
      subIndexChanges.incrementAndGet();
    }
  }

  @Override
  public String getName() {
    return logicName;
  }

  @Override
  public Map<String, Long> getStats() {
    checkIsValid();
    final Map<String, Long> stats = new HashMap<>();
    // the records the last vector index build left out are a count over the whole type, as the CREATE / REBUILD INDEX result
    // reports it, not the value of whichever bucket comes last (issue #10938)
    long skipped = 0;
    boolean vector = false;
    for (final Index index : indexesOnBuckets) {
      final Map<String, Long> bucketStats = ((IndexInternal) index).getStats();
      stats.putAll(bucketStats);
      final Long bucketSkipped = bucketStats.get(LSMVectorIndex.LAST_BUILD_SKIPPED_RECORDS_STAT);
      if (bucketSkipped != null) {
        skipped += bucketSkipped;
        vector = true;
      }
    }
    if (vector)
      stats.put(LSMVectorIndex.LAST_BUILD_SKIPPED_RECORDS_STAT, skipped);
    return stats;
  }

  @Override
  public LSMTreeIndexAbstract.NULL_STRATEGY getNullStrategy() {
    checkIsValid();
    return getFirstUnderlyingIndex().getNullStrategy();
  }

  @Override
  public void setNullStrategy(final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    checkIsValid();
    // each bucket index enforces its own strategy, and the record lands in the bucket chosen by the bucket selection strategy
    for (final IndexInternal index : indexesOnBuckets)
      index.setNullStrategy(nullStrategy);
  }

  @Override
  public boolean isUnique() {
    checkIsValid();
    return getFirstUnderlyingIndex().isUnique();
  }

  /**
   * {@link #isUnique()} for a caller that walks the indexes of a type while a concurrent DDL runs (issue #8859): an index being
   * created has no sub-index yet and one being dropped is invalid, and both make {@link #isUnique()} throw. Such an index has no
   * uniqueness to enforce for the caller, so the answer is false. Never throws.
   */
  public boolean isUniqueIfPresent() {
    if (!valid)
      return false;
    final IndexInternal first = firstOrNull();
    if (first == null)
      return false;
    try {
      return first.isUnique();
    } catch (final IndexException e) {
      return false;
    }
  }

  @Override
  public boolean supportsOrderedIterations() {
    checkIsValid();
    return getFirstUnderlyingIndex().supportsOrderedIterations();
  }

  @Override
  public boolean isAutomatic() {
    return true;
  }

  @Override
  public int getPageSize() {
    checkIsValid();
    return getFirstUnderlyingIndex().getPageSize();
  }

  @Override
  public int getPageSizeForNewFile() {
    checkIsValid();
    // Same definition across every bucket sub-index, so the first one answers for all of them.
    return getFirstUnderlyingIndex().getPageSizeForNewFile();
  }

  @Override
  public long build(final int buildIndexBatchSize, final boolean sharesCallerTransaction,
      final BuildIndexCallback callback) {
    checkIsValid();
    long total = 0;
    for (final IndexInternal index : indexesOnBuckets)
      total += index.build(buildIndexBatchSize, sharesCallerTransaction, callback);
    return total;
  }

  @Override
  public boolean equals(final Object obj) {
    if (!(obj instanceof TypeIndex))
      return false;

    final TypeIndex index2 = (TypeIndex) obj;

    if (!BinaryComparator.equalsString(getName(), index2.getName()))
      return false;

    final List<String> index1Properties = getPropertyNames();
    final List<String> index2Properties = index2.getPropertyNames();

    if (index1Properties.size() != index2Properties.size())
      return false;

    for (int p = 0; p < index1Properties.size(); ++p) {
      if (!index1Properties.get(p).equals(index2Properties.get(p)))
        return false;
    }

    if (indexesOnBuckets.size() != index2.indexesOnBuckets.size())
      return false;

    for (int i = 0; i < indexesOnBuckets.size(); ++i) {
      final Index bIdx1 = indexesOnBuckets.get(i);

      boolean found = false;
      for (int j = 0; j < index2.indexesOnBuckets.size(); j++) {
        final Index bIdx2 = index2.indexesOnBuckets.get(j);
        if (bIdx2.getName().equals(bIdx1.getName())) {
          found = true;
          if (bIdx1.getAssociatedBucketId() != bIdx2.getAssociatedBucketId())
            return false;

          break;
        }
      }

      if (!found)
        return false;
    }

    return true;
  }

  /**
   * Internal Only. Retrieved the underlying indexes.
   */
  public List<IndexInternal> getSubIndexes() {
    return indexesOnBuckets;
  }

  @Override
  public int hashCode() {
    return logicName.hashCode();
  }

  @Override
  public String toString() {
    return logicName;
  }

  @Override
  public void setMetadata(IndexMetadata metadata) {
    throw new UnsupportedOperationException("setMetadata");
  }

  @Override
  public void setMetadata(final JSONObject indexJSON) {
    throw new UnsupportedOperationException("applyMetadataFromSchema");
  }

  @Override
  public boolean setStatus(final INDEX_STATUS[] expectedStatuses, final INDEX_STATUS newStatus) {
    return false;
  }

  @Override
  public int getFileId() {
    return -1;
  }

  @Override
  public PaginatedComponent getComponent() {
    throw new UnsupportedOperationException("getPaginatedComponent");
  }

  @Override
  public Type[] getKeyTypes() {
    checkIsValid();
    return getFirstUnderlyingIndex().getKeyTypes();
  }

  /** Every bucket index of this type index converts keys alike: they share the definition. */
  @Override
  public Object[] convertLookupKeys(final Object[] keys) {
    checkIsValid();
    return getFirstUnderlyingIndex().convertLookupKeys(keys);
  }

  @Override
  public Object[] convertWrittenKeys(final Object[] keys) {
    checkIsValid();
    return getFirstUnderlyingIndex().convertWrittenKeys(keys);
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    checkIsValid();
    return getFirstUnderlyingIndex().getBinaryKeyTypes();
  }

  @Override
  public List<Integer> getFileIds() {
    final List<Integer> ids = new ArrayList<>(indexesOnBuckets.size() * 2);
    for (final IndexInternal idx : indexesOnBuckets)
      ids.addAll(idx.getFileIds());
    return ids;
  }

  @Override
  public void setTypeIndex(final TypeIndex typeIndex) {
    throw new UnsupportedOperationException("setTypeIndex");
  }

  @Override
  public TypeIndex getTypeIndex() {
    return null;
  }

  @Override
  public IndexInternal getAssociatedIndex() {
    return associatedIndex;
  }

  /**
   * The type this index is declared on has been renamed: a derived logic name follows (a manual one is the user's and stays, issue
   * #10751), and so do the sub-indexes on its own buckets. The sub-indexes on the buckets of its sub types name those sub types,
   * which the rename did not touch (issue #10317). A derived COLUMNAR name keeps its suffix, so it never takes the name of a key index
   * on the same properties.
   */
  @Override
  public void updateTypeName(final String newTypeName) {
    if (!manualName)
      rename(nameUnderType(newTypeName));
    updateTypeNameOfSubIndexesOn(type, newTypeName);
  }

  /** The name this index answers to once its type is named {@code typeName}: unchanged for a manual name, derived otherwise. */
  public String nameUnderType(final String typeName) {
    return manualName ? logicName : LocalDocumentType.defaultIndexName(typeName, getPropertyNames(), getType());
  }

  /**
   * The only assignment of the name this index answers to, and the schema's index map follows it in the same step: an index whose
   * name changed while the map kept the old key answered to a name nothing resolved, so DROP INDEX and REBUILD INDEX with the
   * name the catalog printed failed and the retired name still reached it (issue #10751).
   */
  private void rename(final String newName) {
    final String oldName = logicName;
    if (newName.equals(oldName))
      return;
    // indexRenamed() reads the new name from this index, so it is assigned first and given back if the map could not follow
    logicName = newName;
    try {
      type.getSchema().getEmbedded().indexRenamed(oldName, this);
    } catch (final RuntimeException | Error e) {
      logicName = oldName;
      throw e;
    }
  }

  /**
   * Gives the sub-indexes sitting on the buckets of {@code renamedType} its new name, and leaves the others alone. For the
   * sub-indexes of an index {@code renamedType} inherits, which are not part of an index it declares, and which the rename of
   * the type that declares the index must not touch (issue #10317).
   */
  public void updateTypeNameOfSubIndexesOn(final DocumentType renamedType, final String newTypeName) {
    final List<Integer> bucketIds = renamedType.getBucketIds(false);
    for (final IndexInternal idx : indexesOnBuckets)
      if (bucketIds.contains(idx.getAssociatedBucketId()))
        idx.updateTypeName(newTypeName);
  }

  public void setAssociatedIndex(final IndexInternal associatedIndex) {
    this.associatedIndex = associatedIndex;
  }

  @Override
  public int getAssociatedBucketId() {
    return -1;
  }

  public void addIndexOnBucket(final IndexInternal index) {
    checkIsValid();
    if (index instanceof TypeIndex)
      throw new IllegalArgumentException("Invalid subIndex " + index);

    subIndexChanges.incrementAndGet();
    try {
      indexesOnBuckets.add(index);
    } finally {
      subIndexChanges.incrementAndGet();
    }
    index.setTypeIndex(this);
  }

  public void removeIndexOnBucket(final IndexInternal index) {
    checkIsValid();
    if (index instanceof TypeIndex)
      throw new IllegalArgumentException("Invalid subIndex " + index);

    subIndexChanges.incrementAndGet();
    try {
      indexesOnBuckets.remove(index);
    } finally {
      subIndexChanges.incrementAndGet();
    }
    index.setTypeIndex(null);
  }

  public IndexInternal[] getIndexesOnBuckets() {
    return indexesOnBuckets.toArray(new IndexInternal[indexesOnBuckets.size()]);
  }

  @Override
  public boolean recomputeStatistics() {
    // BM25 corpus counters are shared type-wide (the same metadata object backs every bucket sub-index), so recomputing on a
    // single bucket sub-index repairs them for the whole type; this avoids N redundant full-type scans. Returning on the first
    // success is therefore correct: every bucket sub-index of a given type shares one similarity and one metadata object, so
    // they cannot disagree on whether statistics exist.
    for (final IndexInternal idx : indexesOnBuckets)
      if (idx.recomputeStatistics())
        return true;
    return false;
  }

  public int countIndexesOnBuckets() {
    return indexesOnBuckets.size();
  }

  public List<? extends Index> getIndexesByKeys(final Object[] keys) {
    // For full-text indexes, always search all buckets regardless of bucket selection strategy.
    // Full-text queries contain search terms/phrases, not document property values, so bucket
    // selection based on hashing those keys would incorrectly query only one bucket.
    final IndexInternal first = firstOrNull();
    final boolean isFullText = first != null && first.getType() == Schema.INDEX_TYPE.FULL_TEXT;

    if (isFullText) {
      // Full-text searches must scan all buckets to ensure complete results
      return indexesOnBuckets;
    }

    // Partition mapping is stale: some records may sit outside the bucket their key hashes to
    // (issue #832 / #4087). Pruning to the single hash-target sub-index would miss them, so fan out
    // across every sub-index until a `REBUILD TYPE ... WITH repartition = true` relocates the records
    // and clears the flag. Mirrors the cluster-scan planner's gate in SelectExecutionPlanner.
    if (type instanceof LocalDocumentType ldt && ldt.isNeedsRepartition()) {
      ldt.warnIfNeedsRepartition();
      return indexesOnBuckets;
    }

    // Pass the properties these keys belong to, NOT just the values: a record is placed by hashing the type's
    // PARTITION properties, so pruning to the hash of an arbitrary key set lands on an unrelated bucket and the
    // record is silently missed (issue #5589). The strategy compares the two and returns -1 when they differ,
    // which falls through to the full fan-out below.
    final List<String> propNames = getPropertyNames();

    final boolean async =
        DatabaseContext.INSTANCE.getContext(type.getSchema().getEmbedded().getDatabase().getDatabasePath()).perThreadBucketSelection;

    final int bucketIndex = type.getBucketIndexByKeys(propNames, keys, async);

    if (bucketIndex > -1) {
      // USE THE SHARDED INDEX
      List<IndexInternal> polymorphicIndexesOnKeys = type.getPolymorphicBucketIndexByBucketId(
          type.getBuckets(false).get(bucketIndex).getFileId(), propNames);

      // EVERY TYPE BELOW, AT ANY DEPTH, ONCE: the records of a grandchild sit in the grandchild's own buckets, so stopping at the direct
      // children made a lookup of a key held by a grandchild record answer nothing and the UNIQUE index of the root accept a duplicate
      // of it. A type with two super types is below this one through two paths, and the walk meets it once, so its sub-indexes are
      // listed once (the planner adds up the indexes of a key, and the unique check visits each of them)
      final List<DocumentType> subTypes = TypeHierarchy.allSubTypes(type);
      if (!subTypes.isEmpty()) {
        // MODIFIABLE COPY
        polymorphicIndexesOnKeys = new ArrayList<>(polymorphicIndexesOnKeys);

        for (final DocumentType s : subTypes) {
          // `bucketIndex` is only meaningful modulo the bucket count it was computed against (the
          // parent's). A subtype is free to declare a different bucket count, so reusing it here can
          // index past the end of the subtype's own bucket list (issue #5645). Each subtype has to
          // re-derive its own placement through its own strategy and its own modulus instead.
          final int subBucketIndex = s.getBucketIndexByKeys(propNames, keys, async);
          if (subBucketIndex > -1) {
            final List<IndexInternal> subIndexes = s.getPolymorphicBucketIndexByBucketId(
                s.getBuckets(false).get(subBucketIndex).getFileId(), propNames);
            polymorphicIndexesOnKeys.addAll(subIndexes);
          } else {
            // This subtype cannot prune (not partitioned, or its strategy declines): fall back to
            // its own full bucket list rather than skip it or guess with the parent's bucket index.
            for (final Bucket subBucket : s.getBuckets(false))
              polymorphicIndexesOnKeys.addAll(s.getPolymorphicBucketIndexByBucketId(subBucket.getFileId(), propNames));
          }
        }
      }

      // The bucket lists are pruned by property names only, and a COLUMNAR index can sit on the same properties as this one
      return ofThisFamily(polymorphicIndexesOnKeys);
    }

    // SEARCH ON ALL THE UNDERLYING INDEXES
    return indexesOnBuckets;
  }

  /**
   * {@code indexes} without the sub-indexes of the other index family on the same properties: a COLUMNAR one for a key index and the
   * other way round. The same list when there is none, which is the common case.
   */
  private List<IndexInternal> ofThisFamily(final List<IndexInternal> indexes) {
    final IndexInternal first = firstOrNull();
    if (first == null)
      return indexes;
    final boolean columnar = first.getType() == Schema.INDEX_TYPE.COLUMNAR;
    for (int i = 0; i < indexes.size(); i++)
      if ((indexes.get(i).getType() == Schema.INDEX_TYPE.COLUMNAR) != columnar) {
        final List<IndexInternal> filtered = new ArrayList<>(indexes.size() - 1);
        for (final IndexInternal index : indexes)
          if ((index.getType() == Schema.INDEX_TYPE.COLUMNAR) == columnar)
            filtered.add(index);
        return filtered;
      }
    return indexes;
  }

  /**
   * False once the index was dropped or replaced, AND while it lacks the bucket index of a bucket of its type
   * ({@link #isComplete()}): such an index misses every record of that bucket, so a lookup through it answers short, a unique
   * constraint does not hold for that bucket and it must not be reported as usable. The index still serves the calls that
   * repair it (REBUILD INDEX reads its definition through it), which check {@link #isDropped()} only.
   */
  @Override
  public boolean isValid() {
    return valid && isComplete();
  }

  /** Whether the index was dropped or replaced, whatever its bucket indexes: the state its own methods refuse to work in. */
  public boolean isDropped() {
    return !valid;
  }

  /**
   * Whether every bucket the index covers has its bucket index in this index, filled: the buckets of the type AND of its sub types,
   * whose bucket indexes are attached to the index of the type that declares it ({@code LocalDocumentType#addIndexInternal}). An index built and kept by this version always
   * is, outside the instants a DDL statement adds or removes a bucket index; one a rebuild interrupted by an earlier version left
   * behind is not, and stays so until {@code REBUILD INDEX} has given the missing buckets their index and filled it (a bucket index
   * it created and has not filled yet, {@link IndexInternal#isAwaitingFill()}, does not count).
   */
  public boolean isComplete() {
    if (type == null)
      return true;
    final List<Bucket> buckets = type.getBuckets(true);
    final long changes = subIndexChanges.get();
    final long epoch = completenessEpoch.get();
    final Completeness cached = completeness;
    // identity, not equals(): the type's polymorphic bucket list is copy-on-write (CollectionUtils.addToUnmodifiableList/removeFrom...,
    // LocalDocumentType.rebuildPolymorphicBucketsCache replaces it too), so a
    // different instance is exactly "the buckets changed", and comparing by identity keeps this planner hot path allocation-free
    if (cached != null && cached.buckets == buckets && cached.subIndexChanges == changes)
      return cached.complete;

    final boolean complete = findBucketsWithoutIndex(buckets, true, true).isEmpty();
    // odd: a change of the sub-indexes is under way, answered without being remembered
    if ((changes & 1) == 0 && subIndexChanges.get() == changes && completenessEpoch.get() == epoch) {
      completeness = new Completeness(buckets, changes, complete);
      // a refresh that ran after the check above clears what was just stored
      if (completenessEpoch.get() != epoch)
        completeness = null;
    }
    return complete;
  }

  /**
   * The buckets the index covers (its type's and its sub types') that have no bucket index in this index, empty when every bucket
   * has one. A bucket index created and
   * not filled yet counts as there: this answers which buckets need one created.
   */
  public List<Bucket> getBucketsWithoutIndex() {
    return type == null ? List.of() : findBucketsWithoutIndex(type.getBuckets(true), false, false);
  }

  /**
   * The buckets the index covers that have no FILLED bucket index in this index, the ones {@link #isComplete()} counts as missing: a
   * bucket index created and not filled yet ({@link IndexInternal#isAwaitingFill()}) does not cover its bucket. Empty when the index
   * is complete. This answers which buckets a read through the index would miss.
   */
  public List<Bucket> getBucketsWithoutFilledIndex() {
    return type == null ? List.of() : findBucketsWithoutIndex(type.getBuckets(true), false, true);
  }

  /** A type index is never filled itself: its bucket indexes are, each one flagged on its own. */
  @Override
  public void setAwaitingFill(final boolean awaitingFill) {
    throw new UnsupportedOperationException("Index '" + getName() + "' is a type index: only its bucket indexes await a fill");
  }

  /** Forgets the cached answer of {@link #isComplete()}: a bucket index of this index was created or filled. */
  public void refreshCompleteness() {
    completenessEpoch.incrementAndGet();
    completeness = null;
  }

  private List<Bucket> findBucketsWithoutIndex(final List<Bucket> buckets, final boolean firstOnly, final boolean filledOnly) {
    List<Bucket> missing = null;
    for (int i = 0; i < buckets.size(); i++) {
      final int bucketId = buckets.get(i).getFileId();
      boolean found = false;
      for (final IndexInternal onBucket : indexesOnBuckets)
        if (onBucket.getAssociatedBucketId() == bucketId && !(filledOnly && (onBucket.isAwaitingFill() || onBucket.isContentMissing()))) {
          found = true;
          break;
        }
      if (!found) {
        if (missing == null)
          missing = new ArrayList<>(firstOnly ? 1 : 4);
        missing.add(buckets.get(i));
        if (firstOnly)
          break;
      }
    }
    return missing == null ? List.of() : missing;
  }

  /**
   * True once a drop of this index has started, even while it still answers as valid: {@link #drop()} takes the sub-indexes away
   * first and invalidates the index last, so a reader in between can read part of the index, or none of it, without an error.
   */
  public boolean isDropping() {
    return dropping;
  }

  /**
   * Whether the index is online for what it is for, the state SHOW INDEXES and the catalogs report. For a plannable index that
   * is {@link #isReadyForQueries()}; for a COLUMNAR one, which no planner reads, it is valid, not being dropped or populated,
   * {@link #isComplete() complete} and every sub-index {@link IndexInternal#isUsable() usable}. Never throws.
   */
  public boolean isOnline() {
    if (!valid || dropping)
      return false;
    try {
      final IndexInternal first = firstOrNull();
      if (first == null || first.getType() == null)
        return false;
      if (first.getType().isPlannable())
        return isBuiltForQueries();
      // cached on the type's copy-on-write bucket list and the sub-index change counter (#11303)
      if (!isComplete())
        return false;
      if (type instanceof LocalDocumentType local && local.isIndexUnderConstruction(first.getPropertyNames(), first.getType()))
        return false;
      for (final IndexInternal sub : getIndexesOnBuckets())
        if (!sub.isUsable())
          return false;
      return true;
    } catch (final IndexException e) {
      LogManager.instance().log(this, Level.FINE, "Index '%s' is not online: %s", null, getName(), e.getMessage());
      return false;
    }
  }

  /**
   * True when a query can use this index: it was not dropped or rebuilt and its per-bucket sub-indexes exist. DDL runs
   * concurrently with queries: an index being created is registered before its sub-indexes exist (no type yet) and one being
   * dropped stays registered for a while after it was invalidated. Best effort, the index can still go away right after the
   * call, so a caller that reads the metadata of an index must also be ready for an {@link IndexException}. Never throws.
   * <p>
   * An index still being populated by {@code TypeIndexBuilder} is not ready either (issue #9331), nor is one that lacks the
   * filled bucket index of a bucket it covers ({@link #isComplete()}, issue #11303): it misses every record of that bucket, so a
   * lookup through it would answer short with no error, and the planner reads the type instead. The answer is for the planners and
   * lookups: writes, uniqueness checks and index maintenance do not consult it. Nor is an index of a type that is not
   * {@link Schema.INDEX_TYPE#isPlannable() plannable}, whatever its state.
   * <p>
   * Nor is one that is {@link #isHiddenFromTransaction() hidden} from the transaction of the calling thread (issue #14689): the answer
   * is for that transaction, not for the others.
   */
  public boolean isReadyForQueries() {
    return isBuiltForQueries() && !isHiddenFromTransaction();
  }

  /** {@link #isReadyForQueries()} whatever the transaction of the calling thread: for a lookup another thread is going to make. */
  public boolean isBuiltForQueries() {
    if (!valid || dropping)
      return false;
    try {
      final IndexInternal first = firstOrNull();
      // A type no planner or lookup may read (COLUMNAR answers facets only) is never ready for queries
      if (first == null || first.getType() == null || !first.getType().isPlannable())
        return false;
      // cached on the type's copy-on-write bucket list and the sub-index change counter: a hit on the planner's hot path
      if (!isComplete())
        return false;
      // Complete: while TypeIndexBuilder populates it, the index holds the entries of the buckets built so far only (#9331)
      return !(type instanceof LocalDocumentType local) || !local.isIndexUnderConstruction(first.getPropertyNames(), first.getType());
    } catch (final IndexException e) {
      LogManager.instance().log(this, Level.FINE, "Index '%s' is not ready for queries: %s", null, getName(), e.getMessage());
      return false;
    }
  }

  /**
   * Whether this index misses what the transaction of the calling thread wrote (issue #14689): one of its bucket indexes was bound
   * after the transaction first wrote to the bucket, and only the commit queues the entries it owes. The transaction reads the records
   * instead, or is refused by {@link #requireVisibleToTransaction()} where nothing but the index can answer. One volatile read for a
   * transaction no index was created under.
   */
  public boolean isHiddenFromTransaction() {
    if (type == null)
      return false;
    final TransactionContext tx = ((DatabaseInternal) type.getSchema().getEmbedded().getDatabase()).getTransactionIfExists();
    if (tx == null || !tx.mayHideIndexes())
      return false;
    for (final IndexInternal index : indexesOnBuckets)
      if (tx.isIndexHidden(index))
        return true;
    return false;
  }

  /**
   * Refuses a read that has no other way to answer than this index while it is {@link #isHiddenFromTransaction() hidden}.
   *
   * @throws ConcurrentModificationException the retryable conflict: the index is there from the first write of the retry
   */
  public void requireVisibleToTransaction() {
    if (isHiddenFromTransaction())
      throw new ConcurrentModificationException("The index '" + getName() + "' was created on type '" + getTypeName()
          + "' after this transaction wrote to it and does not hold its changes. Please retry the transaction");
  }

  /** {@link #requireVisibleToTransaction()} for an index a statement names: a type index, or the index of one of its buckets. */
  public static void requireVisibleToTransaction(final Index index) {
    final TypeIndex typeIndex = index instanceof TypeIndex named ? named :
        index instanceof IndexInternal onBucket ? onBucket.getTypeIndex() : null;
    if (typeIndex != null)
      typeIndex.requireVisibleToTransaction();
  }

  /**
   * Whether {@code e} is the page manager's answer for the file of an index deleted under a lookup or an open cursor ("File with
   * id n was not found", see {@code FileManager#getFile}). The one place that knows the wording, for the readers that turn it
   * into a stale-index signal when the index is no longer valid (issue #9331).
   */
  public static boolean isFileNotFound(final IllegalArgumentException e) {
    final String message = e.getMessage();
    return message != null && message.startsWith("File with id");
  }

  /**
   * Whether a reader that read through this index since it took {@code snapshot} ({@link #getIndexesOnBuckets()}) read all of
   * it: the index is still valid, no drop has started, and it has the very sub-indexes it had then. A drop takes the
   * sub-indexes away one at a time while the index still answers as valid, so a scan running in that window can come back short
   * without any error (see {@link #drop()}); a reader that must not answer short checks this once the scan is over, and reads
   * again without the index when it is false (#9651).
   */
  public boolean isUnchangedSince(final IndexInternal[] snapshot) {
    if (!valid || dropping)
      return false;
    final IndexInternal[] current = getIndexesOnBuckets();
    if (current.length != snapshot.length)
      return false;
    for (int i = 0; i < current.length; i++)
      if (current[i] != snapshot[i])
        return false;
    return true;
  }

  /**
   * Whether {@code e}, raised by a read of {@code index}, is how the read fails when a concurrent DDL dropped or rebuilt the
   * index under it: an {@link IndexException}, or the page manager's "File with id n was not found" ({@link #isFileNotFound})
   * once the index is no longer valid or a drop of it is under way. A reader that has not returned anything yet can then read without the index (a scan,
   * or another index on the same properties) instead of failing (issues #9331, #9651). Any other exception is the caller's.
   */
  public static boolean isStaleRead(final Index index, final RuntimeException e) {
    if (e instanceof IndexException)
      return true;
    // a drop under way removes the sub-index files while the index still answers as valid
    return e instanceof IllegalArgumentException iae && isFileNotFound(iae) && !(index instanceof TypeIndex typeIndex
        && !typeIndex.isDropped() && !typeIndex.dropping);
  }

  /**
   * Refuses a {@code DROP INDEX} statement naming the bucket index of a type index (issue #11303): the type index would stay, cover
   * the bucket with no index for it, and be unusable by every query and blind to a duplicate key there until {@code REBUILD INDEX}.
   * The type index is dropped instead, which takes all its bucket indexes with it. The schema's own drops of a bucket index (a bucket
   * leaving its type, a rebuild, a repair) do not go through a statement and are not refused.
   */
  public static void requireNotABucketIndex(final Schema schema, final String indexName) {
    if (!schema.existsIndex(indexName))
      return;
    if (schema.getIndexByName(indexName) instanceof IndexInternal internal && internal.getTypeIndex() != null
        && !internal.getTypeIndex().isDropped()) {
      final String typeIndexName = internal.getTypeIndex().getName();
      throw new SchemaException(
          "Index '" + indexName + "' is the bucket index of index '" + typeIndexName + "' and cannot be dropped alone: the index '"
              + typeIndexName + "' would miss every record of that bucket. Drop '" + typeIndexName + "' instead");
    }
  }

  /**
   * Snapshot of the indexes of {@code indexes} that a query can use, see {@link #isReadyForQueries()}. The collection a type
   * hands out can be a live view of its schema map, so it is copied once rather than walked while a concurrent DDL changes it.
   * Best effort: the caller still reads an index's metadata under a try/catch of {@link IndexException}.
   */
  public static List<TypeIndex> filterReadyForQueries(final Collection<TypeIndex> indexes) {
    final List<TypeIndex> result = new ArrayList<>(indexes.size());
    for (final TypeIndex index : indexes) {
      if (index.isReadyForQueries())
        result.add(index);
    }
    return result;
  }

  /**
   * The indexes of {@code indexes} a query could use but for the transaction of the calling thread, which they are
   * {@link #isHiddenFromTransaction() hidden} from: what a reader with no scan to fall back on looks for before it reports that there
   * is no index.
   */
  public static List<TypeIndex> filterHiddenFromTransaction(final Collection<TypeIndex> indexes) {
    List<TypeIndex> result = null;
    for (final TypeIndex index : indexes)
      if (index.isHiddenFromTransaction() && index.isBuiltForQueries()) {
        if (result == null)
          result = new ArrayList<>(2);
        result.add(index);
      }
    return result != null ? result : List.of();
  }

  /**
   * The property names of this index when it can answer an exact key lookup (not a FULL_TEXT, vector or geospatial one, which
   * answer by token or similarity), null when it cannot, when it is still being populated, or when it went away while being
   * read: a concurrent DDL can drop or rebuild an index right after {@link #isReadyForQueries()} said yes (issue #8918).
   */
  public List<String> getPropertyNamesIfExactKeyLookup() {
    try {
      final Schema.INDEX_TYPE indexType = getType();
      return indexType != null && indexType.isExactKeyLookup() && isReadyForQueries() ? getPropertyNames() : null;
    } catch (final IndexException e) {
      return null;
    }
  }

  private void checkIsValid() {
    if (!valid)
      throw new StaleIndexException("Index '" + getName() + "' is not valid. Probably has been drop or rebuilt");
  }

  /** {@link #checkIsValid()} for a raw read: the transaction of the calling thread must see its own changes in the answer. */
  private void checkIsReadable() {
    checkIsValid();
    requireVisibleToTransaction();
  }

  private IndexInternal getFirstUnderlyingIndex() {
    checkIsValid();
    final IndexInternal first = firstOrNull();
    if (first == null)
      throw new StaleIndexException("Index '" + getName() + "' is not valid. Probably has been drop or rebuilt");
    return first;
  }

  /** The first sub-index, or null when none (yet, or any more): a single read, so it cannot race with a concurrent clear(). */
  private IndexInternal firstOrNull() {
    // A single read of the backing array (CopyOnWriteArrayList#get), so it cannot race with a concurrent clear(), and it
    // allocates nothing when the list is populated: the exception below only happens on the rare empty state
    try {
      return indexesOnBuckets.get(0);
    } catch (final IndexOutOfBoundsException e) {
      return null;
    }
  }

  public IndexMetadata getMetadata() {
    // Return stored metadata if available, otherwise delegate to first underlying bucket index
    if (metadata != null)
      return metadata;
    final IndexInternal first = firstOrNull();
    return first == null ? null : first.getMetadata();
  }

  @Override
  public IndexMetadata getMetadataForNewFile() {
    // Same precedence as getMetadata(), but the delegate answers with the type-specific configuration a wrapper index
    // keeps outside the underlying LSM-Tree. Same definition across every bucket sub-index, so the first one answers
    // for all of them.
    if (metadata != null)
      return metadata;
    final IndexInternal first = firstOrNull();
    return first == null ? null : first.getMetadataForNewFile();
  }
}
