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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexKeyCheck;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.serializer.BinaryComparator;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * The records of a range of a property index in the order of its keys, for a plan that has no sort after it (issue #16288): each is served
 * at the position of the whole key it holds, also when a commit changes the record, or gives its slot to a new one, while the range is
 * read. {@link IndexEntryStream} decides, as it does for SQL (issue #16020): this class reads the entries for it and opens the range again
 * after the last key served.
 * <p>
 * The index must hold the values of the properties as its keys, in their order. The bounds are of its leading property.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class OrderedIndexRange implements Iterator<Document>, AutoCloseable {
  /** What is done with the entries whose leading key is null, which an index with NULL_STRATEGY INDEX sorts before every value. */
  public enum NullKeys {
    /** Served where the index has them. */
    AS_INDEXED,
    /** Left out. */
    SKIPPED,
    /** Part of the range, and sorted as openCypher sorts a null: after every value ascending, before them descending. */
    ABOVE_VALUES
  }

  private static final BinaryComparator COMPARATOR = new BinaryComparator();
  private static final Object[]         NULL_KEY   = { null };

  private final DatabaseInternal           database;
  private final TypeIndex                  index;
  private final Object[]                   lower;
  private final boolean                    lowerInclusive;
  private final Object[]                   upper;
  private final boolean                    upperInclusive;
  private final boolean                    ascending;
  private final NullKeys                   nullKeys;
  private final String                     typeName;
  private final WorkGuard                  guard;
  private final int                        trackedRids;
  private final int                        maxResumes;
  private final IndexEntryStream<Document> stream;

  private long        entriesSequence;
  private boolean     olderPins;
  private boolean     opened;
  // The entries with a value, and for ABOVE_VALUES the ones with a null key, read by a cursor of their own
  private IndexCursor values;
  private boolean     valuesDone;
  private IndexCursor nulls;
  private boolean     nullsDone;
  // The entry read last, and whether it was put back to be read again
  private RID         entry;
  private Object[]    entryKey;
  private boolean     entryPending;
  private Document    next;
  // Which entries a SKIP counts without loading their record
  private IndexEntrySkip skipJudge;

  /**
   * @param lower    the lower bound of the leading property, null for none
   * @param upper    the upper bound of the leading property, null for none
   * @param typeName the type a record must be of to be loaded, when the index holds records of others too; null for all of them
   */
  public OrderedIndexRange(final DatabaseInternal database, final TypeIndex index, final Object lower, final boolean lowerInclusive,
      final Object upper, final boolean upperInclusive, final boolean ascending, final NullKeys nullKeys, final String typeName,
      final WorkGuard guard) {
    this(database, index, lower, lowerInclusive, upper, upperInclusive, ascending, nullKeys, typeName, guard,
        IndexEntryStream.MAX_TRACKED_RIDS_PER_KEY, IndexEntryStream.MAX_RESUMES);
  }

  /** For tests, which lower the bounds of {@link IndexEntryStream}. */
  OrderedIndexRange(final DatabaseInternal database, final TypeIndex index, final Object lower, final boolean lowerInclusive,
      final Object upper, final boolean upperInclusive, final boolean ascending, final NullKeys nullKeys, final String typeName,
      final WorkGuard guard, final int trackedRids, final int maxResumes) {
    this.database = database;
    this.index = index;
    this.lower = lower == null ? null : new Object[] { lower };
    this.lowerInclusive = lowerInclusive;
    this.upper = upper == null ? null : new Object[] { upper };
    this.upperInclusive = upperInclusive;
    this.ascending = ascending;
    this.nullKeys = nullKeys;
    this.typeName = typeName;
    this.guard = guard;
    this.trackedRids = trackedRids;
    this.maxResumes = maxResumes;
    this.stream = new IndexEntryStream<>(database, new RangeSearch());
    this.stream.setOrdered(true);
  }

  /** Opens the range now rather than at the first record asked for: a commit published from here on is one that overlaps the read. */
  public void open() {
    if (!opened)
      openFrom(null);
  }

  /** The record is loaded here, not before: asked only when it is wanted. */
  @Override
  public boolean hasNext() {
    if (next == null)
      next = fetchNext();
    return next != null;
  }

  @Override
  public Document next() {
    if (!hasNext())
      throw new NoSuchElementException();
    final Document record = next;
    next = null;
    return record;
  }

  private Document fetchNext() {
    while (true) {
      guard.check();
      if (stream.isRereading()) {
        final Document record = stream.nextRereadRow(guard);
        if (record != null)
          return record;
      } else if (!readEntry()) {
        // the last key may have lost entries to a commit
        if (!stream.hasLostEntries() || !stream.startReread(guard))
          return null;
      } else if (accepts(entry)) {
        if (stream.hasLostEntriesBefore(entryKey)) {
          // what replaced the entries the key before lost comes before this one
          entryPending = true;
          stream.startReread(guard);
        } else {
          final Document record = stream.orderedRow(entry, entryKey, guard);
          if (record != null)
            return record;
        }
      }
    }
  }

  /**
   * Passes over up to {@code n} of the records served next without loading them, for a SKIP that throws them away (issue #11954). Stops
   * before an entry only its record can judge: {@link #next()} answers it, and the caller drops it.
   *
   * @return how many were passed over
   */
  public int skipUnloaded(final int n) {
    if (next != null || stream.isRereading())
      return 0;
    if (skipJudge == null)
      skipJudge = new IndexEntrySkip(database, null);
    int skipped = 0;
    while (skipped < n && readEntry()) {
      guard.check();
      if (!accepts(entry))
        continue;
      if (stream.getResumes() > 0 && stream.wasServedInOrder(entry))
        // a range opened again after the last key served answers the entries of that key again
        continue;
      // Asked for the slot first, as a record is loaded first: a commit that lands between the two is seen
      if (stream.hasLostEntries() || skipJudge.verdict(entry) != IndexEntrySkip.Verdict.ROW || !stream.isOneState()) {
        entryPending = true;
        break;
      }
      // a record passed over is one served: it must not count again if a commit moves it ahead
      stream.servedInOrder(null, entry, entryKey);
      ++skipped;
    }
    return skipped;
  }

  /** Notes a record the caller served from elsewhere, for the range not to serve it too when a commit moves it there. */
  public void remember(final RID rid) {
    stream.remember(rid);
  }

  /** Whether the record was served already. Answers false without looking when no commit was published since the range was opened. */
  public boolean wasServed(final RID rid) {
    // A range opened again has a sequence of its own, which tells nothing of the commit it was opened again for
    return (stream.getResumes() > 0 || !stream.isOneState()) && stream.wasServedInOrder(rid);
  }

  /** How many times the index was opened again after the last key served. Surfaced for tests. */
  int getResumes() {
    return stream.getResumes();
  }

  /** The records checked against their key because a commit overlapped the read. Surfaced for tests. */
  long getVerifiedRows() {
    return stream.getVerifiedRows();
  }

  /** The entries dropped because one of the bounds was reached. Surfaced for tests. */
  long getUnsettledEntries() {
    return stream.getUnsettledEntries();
  }

  @Override
  public void close() {
    if (values != null) {
      values.close();
      values = null;
    }
    if (nulls != null) {
      nulls.close();
      nulls = null;
    }
  }

  private boolean accepts(final RID rid) {
    if (typeName == null)
      return true;
    final DocumentType type = database.getSchema().getTypeByBucketId(rid.getBucketId());
    return type != null && type.instanceOf(typeName);
  }

  /** Opens the range from the entries of {@code key} on, in the direction it is read, or all of it for null. */
  private void openFrom(final Object[] key) {
    close();
    opened = true;
    entryPending = false;
    // Sampled before the first entry is read, so no commit published after it can have been seen
    entriesSequence = database.getPageManager().getPublicationSequence();
    final TransactionContext tx = database.getTransactionIfExists();
    olderPins = tx != null && tx.isRepeatableRead() && tx.holdsPages();

    final boolean nullsApart = nullKeys == NullKeys.ABOVE_VALUES;
    final boolean amongNulls = nullsApart && key != null && isNullKey(key);
    // ascending the null keys come last, descending first
    nullsDone = !nullsApart || !ascending && key != null && !amongNulls;
    valuesDone = ascending && amongNulls;
    if (!valuesDone)
      values = openValues(amongNulls ? null : key);
  }

  /**
   * Through the guarded readers: an index a concurrent CREATE, REBUILD or DROP INDEX is changing answers short with no error, and a LIMIT
   * stops at the first row it likes without ever reaching the end of the stream (issue #14062).
   */
  private IndexCursor openValues(final Object[] key) {
    Object[] from = key;
    boolean fromInclusive = true;
    if (from == null) {
      from = ascending ? lower : upper;
      fromInclusive = ascending ? lowerInclusive : upperInclusive;
    }
    if (from == null && ascending && nullKeys != NullKeys.AS_INDEXED && upper == null
        && index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX) {
      // past the null keys that lead an index holding them
      from = NULL_KEY;
      fromInclusive = false;
    }
    final Object[] to = ascending ? upper : lower;
    if (to != null)
      return index.rangeForQuery(ascending, from, fromInclusive, to, ascending ? upperInclusive : lowerInclusive);
    return from == null ? index.iteratorForQuery(ascending) : index.iteratorForQuery(ascending, from, fromInclusive);
  }

  /** Reads the next entry into {@link #entry} and {@link #entryKey}; false when the range is done. */
  private boolean readEntry() {
    if (entryPending) {
      entryPending = false;
      return true;
    }
    open();
    if (!ascending && readNullEntry())
      return true;
    while (!valuesDone) {
      if (!values.hasNext()) {
        valuesDone = true;
        break;
      }
      guard.check();
      final Identifiable found = values.next();
      // at the tail of a range whose last keys are all deleted
      if (found == null)
        continue;
      final Object[] key = values.getKeys();
      if (nullKeys != NullKeys.AS_INDEXED && isNullKey(key)) {
        if (ascending)
          continue;
        // descending the null keys trail the values
        valuesDone = true;
        break;
      }
      entry = found.getIdentity();
      entryKey = key;
      return true;
    }
    return ascending && readNullEntry();
  }

  /** The next entry whose key is null: they lead the index. */
  private boolean readNullEntry() {
    if (nullsDone)
      return false;
    if (nulls == null)
      nulls = index.iteratorForQuery(true);
    while (nulls.hasNext()) {
      guard.check();
      final Identifiable found = nulls.next();
      if (found == null)
        continue;
      final Object[] key = nulls.getKeys();
      if (!isNullKey(key))
        break;
      entry = found.getIdentity();
      entryKey = key;
      return true;
    }
    nulls.close();
    nulls = null;
    nullsDone = true;
    return false;
  }

  private static boolean isNullKey(final Object[] key) {
    return key == null || key.length == 0 || key[0] == null;
  }

  private final class RangeSearch implements IndexEntryStream.Search<Document> {
    @Override
    public String indexName() {
      return index.getName();
    }

    @Override
    public List<Integer> indexFileIds() {
      return index.getFileIds();
    }

    @Override
    public long entriesSequence() {
      return entriesSequence;
    }

    @Override
    public boolean readsOlderPins() {
      return olderPins;
    }

    @Override
    public boolean accepts(final RID rid) {
      return OrderedIndexRange.this.accepts(rid);
    }

    @Override
    public Document load(final RID rid) {
      try {
        return rid.asDocument();
      } catch (final RecordNotFoundException e) {
        return null;
      }
    }

    @Override
    public Document recordOf(final Document row) {
      return row;
    }

    @Override
    public List<RID> lookupKeyAgain(final Object key, final WorkGuard guard) {
      final List<RID> rids = new ArrayList<>();
      try (final IndexCursor cursor = index.getForQuery((Object[]) key)) {
        while (cursor.hasNext()) {
          guard.checkPeriodically(rids.size());
          rids.add(cursor.next().getIdentity());
        }
      }
      return rids;
    }

    @Override
    public boolean mayHoldEntryKey(final Document record, final Object[] key) {
      return IndexKeyCheck.mayBeIndexedUnder(database, index, record, key);
    }

    @Override
    public boolean isFoundBySearch(final Document record, final Object[] key) {
      if (hasKeyInRange(record))
        return true;
      final Document indexed = database.getIndexer().getIndexedStateIfDifferent(record);
      return indexed != null && hasKeyInRange(indexed);
    }

    private boolean hasKeyInRange(final Document record) {
      final boolean[] found = { false };
      database.getIndexer().forEachIndexKey(index, record, key -> found[0] |= isInRange(key));
      return found[0];
    }

    private boolean isInRange(final Object[] key) {
      if (isNullKey(key))
        return nullKeys != NullKeys.SKIPPED && lower == null && upper == null
            && index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX;
      try {
        final Object[] converted = index.convertLookupKeys(key);
        final byte[] keyTypes = index.getBinaryKeyTypes();
        return isInside(keyTypes, converted, lower, lowerInclusive, 1) && isInside(keyTypes, converted, upper, upperInclusive, -1);
      } catch (final IllegalArgumentException e) {
        // a value the key type cannot read is under no key
        return false;
      }
    }

    private boolean isInside(final byte[] keyTypes, final Object[] key, final Object[] bound, final boolean inclusive, final int sign) {
      if (bound == null)
        return true;
      final int compared = LSMTreeIndexAbstract.compareKeys(COMPARATOR, keyTypes, key, index.convertLookupKeys(bound)) * sign;
      return compared > 0 || compared == 0 && inclusive;
    }

    @Override
    public int trackedRidsPerKey() {
      return trackedRids;
    }

    @Override
    public int maxResumes() {
      return maxResumes;
    }

    @Override
    public void resumeFrom(final Object[] key) {
      openFrom(key);
    }
  }
}
