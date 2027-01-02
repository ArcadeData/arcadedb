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
package com.arcadedb.database;

import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IndexKeyEquality;
import com.arcadedb.index.PendingIndexRemovals;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.IntHashSet;

import java.util.*;
import java.util.function.Function;
import java.util.logging.Level;

public class TransactionIndexContext {
  /**
   * {@link #newKeyEntries()} as a non-capturing function, so {@code computeIfAbsent} on the hot path neither allocates a lambda per
   * call nor a per-key map for a key that is already there (#13022).
   */
  private static final Function<ComparableKey, Map<IndexKey, IndexKey>>    NEW_KEY_ENTRIES = key -> newKeyEntries();
  private final DatabaseInternal                                             database;
  private       Map<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> indexEntries = new LinkedHashMap<>(); // MOST COMMON USE CASE INSERTION IS ORDERED, USE AN ORDERED MAP TO OPTIMIZE THE INDEX
  /**
   * Append-only lane for indexes that declare {@link IndexInternal#isTransactionKeyOrderRequired()}
   * {@code false} (issue #5411). Entries replay at commit in the exact order they were queued, so
   * the last operation on a given key wins with no key-ordered bookkeeping: no {@code ComparableKey}
   * comparison chain, no per-key value map. Used by {@code LSM_SPARSE_VECTOR}, whose single record
   * queues one entry per non-zero dimension.
   */
  private final Map<String, List<IndexKey>>                                  unorderedEntries = new LinkedHashMap<>();
  /**
   * The index each lane above belongs to, remembered when the lane is opened rather than resolved back from its
   * name at commit time (issue #6105).
   * <p>
   * A lane is keyed by the name the index answered to when its first entry was queued, and an {@code LSM_VECTOR}
   * index renames itself when it is compacted - it is named after the component file it holds, and a compaction
   * swaps that file in. That compaction runs on the async executor, so it can land between an entry being queued
   * and this transaction committing. Resolving the lane by its name would then find nothing, and {@link #commit(TransactionContext)}
   * would discard it under the rule that drops the lanes of indexes dropped mid-transaction (TYPE DROP): the record
   * is written, the index entry is silently lost.
   * <p>
   * Holding the reference lets the lane ask the index what it is called now instead of assuming it is still called
   * what it was called then. Everything else is unchanged: the current name goes to the same schema lookup as
   * before, so a renamed index is kept, a genuinely dropped one is still discarded, and the schema stays the sole
   * authority on which object that name resolves to (see {@link #laneIndexName} for why that distinction matters).
   */
  private final Map<String, IndexInternal>                                   indexPerLane     = new HashMap<>();

  /**
   * Monotonic write-order stamp handed to every entry {@link #addIndexKeyLock} queues, so an entry can be compared
   * with another by WHEN it was written and not only by what key it carries. See {@link IndexKey#sequence}.
   */
  private       int                                                          sequence;

  /**
   * The lanes of one index, reachable by the index ITSELF rather than by any of the names it has answered to
   * (issue #7967).
   * <p>
   * {@link #getIndexKeyLanes} used to answer by walking {@link #indexEntries} and asking {@link #indexPerLane} who
   * owned each lane. That is O(distinct indexes this transaction has touched) - and it is paid on EVERY dense
   * vector search issued from a transaction that has written to some OTHER index, for a search whose own index was
   * never written to and whose honest answer is "nothing". Keeping the answer here makes that the one hash lookup
   * it should always have been, and the lanes of an index that HAS been written to are found the same way.
   * <p>
   * An {@link IdentityHashMap} and not a {@link HashMap}: the question is which lanes belong to THIS object, which
   * is exactly the comparison the walk it replaces made ({@code owner != index}), and an index is free to define
   * equality however it likes without that becoming an aliasing bug here.
   */
  private final IdentityHashMap<IndexInternal, List<TreeMap<ComparableKey, Map<IndexKey, IndexKey>>>> orderedLanesPerIndex = new IdentityHashMap<>();

  /**
   * Whether any lane in {@link #indexEntries} has no owner recorded in {@link #indexPerLane}, which is only ever
   * true for lanes restored wholesale by {@link #setKeys}. Those cannot be resolved by identity - there is no
   * reference to resolve - so while one is present {@link #getIndexKeyLanes} falls back to the by-name walk rather
   * than answering from {@link #orderedLanesPerIndex} and silently missing it.
   */
  private       boolean                                                      lanesWithoutOwner;

  /**
   * How many times the lanes have CHANGED, in any way that could change what a reader of them would see: an entry
   * queued, an entry taken back, a lane dropped, the whole set replaced (issue #7967).
   * <p>
   * The stamp a cached read-your-own-writes view is kept under. A view built while this read {@code v} describes
   * the lanes exactly as long as it still reads {@code v}, so a cache keyed on it cannot go stale - which matters
   * because a stale one is not a slow search, it is a wrong answer. Deliberately bumped by the REMOVAL paths too,
   * where nothing is queued and {@link #sequence} therefore does not move.
   */
  private       long                                                         laneVersion;

  /** Per-index cached read view, valid only while {@link #laneVersion} still reads {@link #cachedViewVersion}. */
  private       IdentityHashMap<IndexInternal, Object>                       cachedViews;
  private       long                                                         cachedViewVersion = -1L;

  /** The cached stand-in for "this transaction has written nothing to this index". See {@link #cacheIndexView}. */
  public static final Object NO_VIEW = new Object();
  /**
   * The holders of the reusable undo journal kept when a statement or a transaction ends: what the entries of one record need.
   * A statement that journals more regrows the journal, allocating about 40 bytes for each holder past this bound, which a bulk
   * statement of thousands of records pays once per statement, a small fraction of the records it writes (measured in issue #13107).
   */
  static final int RECORD_UNDO_RETAINED = 256;

  /**
   * The journal of what one record's indexing added, so it can be taken back exactly (issue #7467).
   * <p>
   * {@code LocalDatabase.createRecordNoLock} writes the record body, assigns its identity and increments the
   * bucket delta BEFORE {@code DocumentIndexer.createDocument} runs the unique check, so a
   * {@link DuplicatedKeyException} raised there used to leave the record in the transaction with no index entry
   * to find it by. Every caller that tallies the failure and carries on - the {@code /ws} insert session, the
   * gRPC stream, an HTTP batch, a SQL script with its own error handling - then committed a record that the
   * index denies and the acknowledgement denies. Undoing the record body is only half of the retraction: the
   * indexes BEFORE the one that refused already hold an entry for it, and those have to go back too.
   * <p>
   * Reverse order, and restoring the DISPLACED entry rather than simply dropping ours, is what makes it exact: a
   * unique index keys its per-key map on the key alone, so an {@code ADD} can overwrite an earlier {@code REMOVE}
   * (a delete-then-reinsert of the same key in one transaction) and the {@code REPLACE}/{@code oldRid} that
   * records it. Dropping ours would take the earlier operation with it and leave a stale index entry behind.
   * <p>
   * The list is REUSED across records - only its size is reset - so an insert-heavy workload allocates the
   * holders once rather than once per record. Nothing is recorded while disarmed, which is every path but the one
   * that is about to have to undo.
   */
  private       RecordUndoEntry[]                                            recordUndo       = new RecordUndoEntry[0];
  /** How many holders {@link #recordUndo} has been given, the first of its slots: the others are null. */
  private       int                                                          recordUndoHolders;
  /** How many entries {@link #recordUndo} holds right now; -1 when nothing is journalled. */
  private       int                                                          recordUndoSize   = -1;
  /** Where the entries of the record being indexed right now begin: the ones before it belong to the statement (issue #10346). */
  private       int                                                          recordUndoMark;
  /**
   * Whether a statement of the caller's transaction journals what it queues, to take it back if it fails (issue #10346). The journal is
   * the one {@link #armRecordUndo()} fills for a single record, kept across the records of the statement: the record's slice is the
   * tail of it, and taking the record back pops its slice without touching what the earlier records of the statement queued.
   */
  private       boolean                                                      statementJournal;
  /** A lane the journal points at was dropped or replaced, so taking the statement back would leave the lanes wrong. */
  private       boolean                                                      statementJournalBroken;
  /** The journal is dropped, and the statement can no longer be taken back, past this many entries: a bulk statement must not hold one holder per key. */
  private       int                                                          statementJournalLimit;
  /** Whether a write of a UNIQUE key asks the committed index for the key at once: see {@link #armEarlyUniqueCheck()}. */
  private       boolean                                                      earlyUniqueCheck;

  /**
   * One journalled index-map mutation. Mutable and reused: {@link #recordUndo} hands the same holders back out
   * for the next record rather than allocating a new one per index key.
   */
  private static final class RecordUndoEntry {
    /** The append-only lane the entry was appended to, or {@code null} when this is an ordered-lane entry. */
    private List<IndexKey>                                  lane;
    /** The lane this entry belongs to, so an undo that empties the lane can drop it. */
    private String                                          indexName;
    /** Ordered lane: the per-index key map, the per-key value map, and what our put displaced from it. */
    private TreeMap<ComparableKey, Map<IndexKey, IndexKey>> keys;
    private ComparableKey                                   key;
    private Map<IndexKey, IndexKey>                         values;
    private IndexKey                                        added;
    private IndexKey                                        displaced;

    private void ordered(final String indexName, final TreeMap<ComparableKey, Map<IndexKey, IndexKey>> keys,
        final ComparableKey key, final Map<IndexKey, IndexKey> values, final IndexKey added, final IndexKey displaced) {
      this.lane = null;
      this.indexName = indexName;
      this.keys = keys;
      this.key = key;
      this.values = values;
      this.added = added;
      this.displaced = displaced;
    }

    private void appended(final String indexName, final List<IndexKey> lane) {
      this.lane = lane;
      this.indexName = indexName;
      this.keys = null;
      this.key = null;
      this.values = null;
      this.added = null;
      this.displaced = null;
    }

    /** Drops the references the holder is keeping alive, so a reused journal pins nothing between records. */
    private void clear() {
      this.lane = null;
      this.indexName = null;
      this.keys = null;
      this.key = null;
      this.values = null;
      this.added = null;
      this.displaced = null;
    }
  }

  public static class IndexKey {
    public final boolean           unique;
    public final Object[]          keyValues;
    public final RID               rid;
    /**
     * Where this entry sits in the transaction's WRITE order, counted by {@link #sequence} (issue #7971).
     * <p>
     * The ordered lane replays its entries in {@code ComparableKey} order, which for most indexes is exactly what
     * the receiving structure wants. It is not what a structure that holds ONE value per RID wants: a dense vector
     * index that is handed two embeddings of the same record - two different keys, so nothing dedups them - would
     * otherwise keep whichever key sorted last, i.e. a hash of the vector's contents rather than the rewrite the
     * application actually ran last. Carrying the write order on the entry lets {@link #commit(TransactionContext)} pick the last
     * write for a RID instead of the last key.
     * <p>
     * Zero on every entry a lane restored wholesale by {@link #setKeys} carries, which records no write order. The
     * per-RID pick then falls back to the first entry in key order - exactly what that path did before this field
     * existed, so it is left no worse than it was rather than silently given a wrong answer.
     * <p>
     * <b>Deliberately NOT part of {@link #equals}/{@link #hashCode}</b>, and it must stay that way. The per-key map
     * in {@code addIndexKeyLock} identifies an entry by its key (and, on a non-unique index, its RID) so that a
     * later operation on the same key REPLACES the earlier one - which is what collapses a {@code REMOVE} onto the
     * {@code ADD} it retires. Including the write order in equality would make every entry distinct, the map would
     * accumulate one per write instead of one per key, and the dedup this class is built around would quietly stop
     * happening (PR #8001 review).
     */
    public final int               sequence;
    public       RID               oldRid; // for REPLACE created from same-bucket REMOVE→ADD: the old RID being replaced
    /**
     * Set on the REMOVE or REPLACE of a UNIQUE key that follows a removal of the whole key ({@code Index.remove(keys)}, a REMOVE with no
     * RID) in this transaction (issue #14356): every entry the index holds under the key goes at commit, and the key is free in this
     * index for the holder the entry names. A unique key keeps one entry, so the operations that displace the key-wide REMOVE carry it
     * on: the removal stays key-wide whatever REMOVE, ADD or REPLACE of the key follows it. Read it through
     * {@link PendingIndexRemovals#removesWholeKey}, which answers for the REMOVE with no RID too.
     */
    public       boolean           wholeKeyRemoved;
    public       IndexKeyOperation operation;

    public enum IndexKeyOperation {
      REMOVE, ADD, REPLACE // @compatibility < 25.3.2: 0 = REMOVE, 1 = ADD. 2 = REPLACE introduced with 25.3.2
    }

    public IndexKey(final boolean unique, final IndexKeyOperation operation, final Object[] keyValues, final RID rid) {
      this(unique, operation, keyValues, rid, 0);
    }

    public IndexKey(final boolean unique, final IndexKeyOperation operation, final Object[] keyValues, final RID rid,
        final int sequence) {
      this.unique = unique;
      this.operation = operation;
      this.keyValues = keyValues;
      this.rid = rid;
      this.sequence = sequence;
    }

    @Override
    public boolean equals(final Object o) {
      if (this == o)
        return true;
      if (!(o instanceof IndexKey indexKey))
        return false;
      // an all-null key is exempt from uniqueness: its entries belong to different records, so the RID tells them apart (issue #9237)
      if (unique && !LSMTreeIndexAbstract.isKeyNull(keyValues))
        return IndexKeyEquality.sameTuple(keyValues, indexKey.keyValues);
      return Objects.equals(rid, indexKey.rid) && IndexKeyEquality.sameTuple(keyValues, indexKey.keyValues);
    }

    @Override
    public int hashCode() {
      // THE VALUES OF Objects.hash(tuple) AND Objects.hash(rid, tuple), WITHOUT THEIR VARARGS Object[] AND BOXED INT: THE ITERATION ORDER OF THE PER-KEY
      // MAP, WHICH A COMMIT REPLAYS IN, DEPENDS ON THEM
      if (unique && !LSMTreeIndexAbstract.isKeyNull(keyValues))
        return 31 + IndexKeyEquality.hashTuple(keyValues);
      return 31 * (31 + Objects.hashCode(rid)) + IndexKeyEquality.hashTuple(keyValues);
    }

    @Override
    public String toString() {
      return "IndexKey(" + operation + Arrays.toString(keyValues) + ")";
    }
  }

  /**
   * #4947: navigation key for TreeMap positioning with PARTIAL (prefix) keys. ComparableKey.compareTo
   * returns 0 for any entry sharing the prefix, so ceiling/floor/higher/lower land on whichever
   * prefix-equal node the tree walk reaches first - the MIDDLE of the run - silently skipping the other
   * entries of the run during in-tx iteration. A biased key never compares equal: bias -1 sorts before the
   * whole prefix run (ceiling finds the run's FIRST entry), bias +1 after it (higher skips the whole run;
   * floor finds its LAST entry). For full-length keys the bias degenerates to the exact same navigation the
   * raw key gives, so callers can use it unconditionally.
   */
  private static class NavigationKey extends ComparableKey {
    private final int bias;

    private NavigationKey(final Object[] values, final int bias) {
      super(values);
      this.bias = bias;
    }

    @Override
    public int compareTo(final ComparableKey that) {
      final int cmp = super.compareTo(that);
      return cmp != 0 ? cmp : bias;
    }
  }

  /** Navigation key sorting BEFORE every entry whose key starts with {@code keys} (see {@link NavigationKey}). */
  public static ComparableKey lowNavigationKey(final Object[] keys) {
    return new NavigationKey(keys, -1);
  }

  /** Navigation key sorting AFTER every entry whose key starts with {@code keys} (see {@link NavigationKey}). */
  public static ComparableKey highNavigationKey(final Object[] keys) {
    return new NavigationKey(keys, 1);
  }

  public static class ComparableKey implements Comparable<ComparableKey> {
    public final Object[] values;

    public ComparableKey(final Object[] values) {
      this.values = values;
    }

    @Override
    public boolean equals(final Object o) {
      if (this == o)
        return true;
      if (o == null || getClass() != o.getClass())
        return false;
      final ComparableKey that = (ComparableKey) o;
      return IndexKeyEquality.sameTuple(values, that.values);
    }

    @Override
    public int hashCode() {
      return IndexKeyEquality.hashTuple(values);
    }

    @Override
    public int compareTo(final ComparableKey that) {
      for (int i = 0; i < values.length; i++) {
        final Object v1 = values[i];
        final Object v2 = that.values[i];

        int cmp = 0;
        if (v1 == v2) {
        } else if (v1 == null) {
          // #4947: nulls sort LOW, matching BinaryComparator.compare and LSMTreeIndexAbstract.compareKey.
          // The tx overlay used nulls-HIGH here, so with NULL_STRATEGY.INDEX and composite keys containing
          // nulls, the cursor's TreeMap navigation (ceiling/floor/higher/lower) disagreed with the disk
          // merge order: uncommitted entries could be skipped or emitted out of order during in-tx iteration.
          return -1;
        } else if (v2 == null) {
          return 1;
        } else if (v1 instanceof Long long1 && v2 instanceof Long long2) {
          // THE COMMON KEY, AHEAD OF THE LONG CHAIN OF TYPE TESTS OF BinaryComparator.compareTo
          cmp = Long.compare(long1, long2);
        } else if (v1 instanceof List<?> list && v2 instanceof List<?> list1) {

          // the order the index keys have on disk (BinaryComparator.compare), total over unorderable elements (issue #13425)
          return CollectionUtils.compareIndexKeys(list, list1);

        } else if (v1 instanceof List<?> l1) {
          for (int j = 0; j < l1.size(); j++) {
            cmp = j > 0 ? 1 : BinaryComparator.compareTo(l1.get(j), v2);
            if (cmp != 0)
              return cmp;
          }
        } else if (v2 instanceof List<?> l2) {
          for (int j = 0; j < l2.size(); j++) {
            cmp = j > 0 ? -1 : BinaryComparator.compareTo(v1, l2.get(j));
            if (cmp != 0)
              return cmp;
          }
        } else
          cmp = BinaryComparator.compareTo(v1, v2);

        if (cmp != 0)
          return cmp;
      }
      return 0;
    }
  }

  public TransactionIndexContext(final DatabaseInternal database) {
    this.database = database;
  }

  /**
   * Makes every write of a UNIQUE key ask the committed index for the key when it is written, instead of leaving the question to the
   * commit. A key held by another record of this transaction is refused at the write already; one held by a committed record was
   * refused only at commit, which a client that answers each statement of an explicit transaction (a Bolt client, whose driver turns
   * the failure of a statement into a unique-constraint error, and whose COMMIT failure it cannot tell from any other) sees one step
   * too late (issue #13573). The write is refused where a duplicate inside the transaction is, so the record and the statement are
   * undone the same way. Off by default: an embedded transaction pays nothing. Cleared by {@link #reset()}, so a transaction that
   * begins again asks again.
   * <p>
   * The commit still makes its own check under its locks, which is the one that guards the index: this one only answers sooner, and
   * reads without them. It never repairs a dangling entry, which the commit does.
   */
  public void armEarlyUniqueCheck() {
    earlyUniqueCheck = true;
  }

  /**
   * Takes {@link #armEarlyUniqueCheck()} back, for a caller that armed the check for one statement of a transaction that is not its
   * own (the dry run of a gRPC insert inside a client transaction, issue #14734): the statements after it are answered as the
   * owner of the transaction asked.
   */
  public void disarmEarlyUniqueCheck() {
    earlyUniqueCheck = false;
  }

  /** Whether {@link #armEarlyUniqueCheck()} is in force: called since the transaction began, and not taken back. */
  public boolean isEarlyUniqueCheckArmed() {
    return earlyUniqueCheck;
  }

  /**
   * The check {@link #armEarlyUniqueCheck()} asks for, made right before {@code rid} is queued as the holder of {@code keyValues}.
   * A lookup made inside a transaction already leaves out the holders the transaction has taken off the key, so whoever it answers
   * besides {@code rid} is a committed holder still in place: the order is the one of the writes, as in Neo4j. A key freed first
   * and taken next is accepted, within one statement too; a key taken while its committed holder still has it is refused, even
   * when a later write of the statement would have freed it (two records swapping their keys, the taker written first).
   * <p>
   * The refusal is the one the commit gives ({@link #claimedKeyRefusal}): a holder found while this transaction takes the key off
   * another record got the key from a concurrent commit, which is a conflict to retry and no duplicate (issue #14071).
   *
   * @param comparableKey the key of {@code key} as the lanes are keyed by it
   *
   * @throws DuplicatedKeyException          when a committed record this transaction has not taken off the key holds it
   * @throws ConcurrentModificationException when a concurrent commit gave the key this transaction takes off a record to another
   */
  private void checkKeyIsFreeInCommittedIndex(final IndexInternal index, final ComparableKey comparableKey, final IndexKey key) {
    if (key.rid.equals(key.oldRid))
      // the record takes back the key this transaction took off it: no lookup can find another holder the commit would not
      return;
    if (isUniqueCheckDeferred(index))
      return;
    final TypeIndex typeIndex = index.getTypeIndex();
    final Index searched = uniqueCheckIndexOf(index, typeIndex);
    if (searched != null)
      // every entry of the key: one of them can be the record itself, written back under a key it already holds, and any number can
      // be dangling. A unique key has one live holder, so the cursor is short
      try (final IndexCursor found = searched.get(key.keyValues, -1)) {
        // WALKED ONLY WHEN A HOLDER IS FOUND: A WRITE OF A NEW KEY NEVER NEEDS IT
        KeyRemovals removed = null;
        boolean removedCollected = false;
        while (found.hasNext()) {
          final RID holder = found.next().getIdentity();
          if (holder.equals(key.rid))
            continue;
          if (!removedCollected) {
            removed = removedFromKeyByThisTransaction(index, comparableKey, key);
            removedCollected = true;
          }
          if (removed != null && removed.takesOff(holder))
            // DELETED IN TX
            continue;
          if (isLiveRecord(holder))
            throw claimedKeyRefusal(searched, key, holder, removed);
        }
      }
    final List<LSMTreeIndex> withLegacyKeys = indexesWithLegacyKeys(index);
    if (withLegacyKeys != null)
      checkUniqueLegacyKeys((LSMTreeIndex) index, key, withLegacyKeys);
    if (searched instanceof final TypeIndex checked && checked.mayHoldEqualNumbersApart())
      checkUniqueEqualNumbers(checked, null, key);
  }

  /**
   * What this transaction takes off {@code comparableKey} in the index the uniqueness of {@code index} is checked across, as
   * {@link #getTxDeletedEntries()} collects it for the commit, for one key and with the entry about to be queued: null when it takes
   * nothing.
   *
   * @param index   the index {@code pending} is queued on
   * @param pending the entry not queued yet, whose {@code oldRid} and removal of the whole key the lanes do not all show
   */
  private KeyRemovals removedFromKeyByThisTransaction(final IndexInternal index, final ComparableKey comparableKey,
      final IndexKey pending) {
    final Index owner = uniquenessScopeOf(index);
    KeyRemovals removed = KeyRemovals.collect(null, pending, index);
    for (final Map.Entry<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> lane : indexEntries.entrySet()) {
      final Map<IndexKey, IndexKey> entries = lane.getValue().get(comparableKey);
      if (entries == null)
        continue;
      final IndexInternal laneIndex = resolveIndex(lane.getKey());
      if (!laneIndex.isUnique() || uniquenessScopeOf(laneIndex) != owner)
        continue;
      for (final IndexKey entry : entries.values())
        removed = KeyRemovals.collect(removed, entry, laneIndex);
    }
    return removed;
  }

  /**
   * The index whose keys are unique together with those of {@code index}, the one its uniqueness is checked across
   * ({@link #uniqueCheckIndexOf}): its type index, or the index itself when it is a manual one, which belongs to no type. Two manual
   * indexes hold unrelated keys, so what a transaction takes off a key of one says nothing about the same key in the other.
   */
  private Index uniquenessScopeOf(final IndexInternal index) {
    return uniqueCheckIndexOf(index, index.getTypeIndex());
  }

  /**
   * What a transaction takes off one key of a unique index, for the unique checks to ask about a holder found in the committed index:
   * the records it names, and the removals of the whole key (issue #14356). A removal of the whole key frees it in the index it ran on
   * and nowhere else: the bucket index of a type frees it for the records of its bucket, a manual index for every record.
   */
  private static final class KeyRemovals {
    private Set<RID> rids;
    private BitSet   freedBuckets;
    private boolean  freedForAll;

    /**
     * Folds what {@code entry}, an entry of the key queued on {@code laneIndex}, takes off the key into {@code current}, created on
     * the first removal: the one definition of it for both checks.
     */
    private static KeyRemovals collect(KeyRemovals current, final IndexKey entry, final IndexInternal laneIndex) {
      if (entry.operation == IndexKey.IndexKeyOperation.ADD)
        return current;
      if (PendingIndexRemovals.removesWholeKey(entry)) {
        if (current == null)
          current = new KeyRemovals();
        // a bucket index of a type holds the records of its bucket only; a manual one, of no type, any record
        final int bucketId = laneIndex.getTypeName() != null ? laneIndex.getAssociatedBucketId() : -1;
        if (bucketId < 0)
          current.freedForAll = true;
        else {
          if (current.freedBuckets == null)
            current.freedBuckets = new BitSet();
          current.freedBuckets.set(bucketId);
        }
      }
      // oldRid is the committed RID a REPLACE, or a REMOVE that displaced one (issue #8961), stands for. A REPLACE removes nothing else:
      // its rid is the new claimant, which must not be exempted
      if (entry.oldRid != null)
        current = addRid(current, entry.oldRid);
      if (entry.operation == IndexKey.IndexKeyOperation.REMOVE && entry.rid != null)
        current = addRid(current, entry.rid);
      return current;
    }

    private static KeyRemovals addRid(KeyRemovals current, final RID rid) {
      if (current == null)
        current = new KeyRemovals();
      if (current.rids == null)
        current.rids = new HashSet<>(2);
      current.rids.add(rid);
      return current;
    }

    /** Whether the transaction takes the key off {@code holder}, a record the committed index has under it. */
    private boolean takesOff(final RID holder) {
      return freedForAll || (rids != null && rids.contains(holder)) || (freedBuckets != null && holder.getBucketId() >= 0
          && freedBuckets.get(holder.getBucketId()));
    }

    /** The records the transaction names as it takes the key off them, or null when it names none. */
    private Set<RID> namedRecords() {
      return rids == null || rids.isEmpty() ? null : rids;
    }
  }

  /**
   * Whether {@code rid} is a record and no dangling index entry (issues #4501 and #5279): it loads, or it is there in the committed
   * state this transaction's older image of the page does not show. The one test of both unique checks: the commit repairs a
   * dangling entry under its locks, the early check only reads and leaves the entry to it.
   */
  private boolean isLiveRecord(final RID rid) {
    try {
      database.lookupByRID(rid, true);
      return true;
    } catch (final RecordNotFoundException e) {
      // #5279: "not found" is only evidence of a dirty index when the record is missing from the COMMITTED
      // state too. This transaction reads through its OWN image of the record's page, which can be older
      // than the committed one - since concurrent inserts into the same bucket now take different slots of
      // the same page, a transaction that already modified that page cannot see a record a concurrent
      // transaction committed into it. Repairing then would silently delete a HEALTHY index entry and let a
      // duplicate key through: the key is really taken, so fail like any other duplicate.
      return existsInCommittedState(rid);
    }
  }

  public void removeIndex(final String indexName) {
    // The lane goes with the entries a statement journal may point at (issue #10346)
    statementJournalBroken = statementJournal;
    final TreeMap<ComparableKey, Map<IndexKey, IndexKey>> ordered = indexEntries.remove(indexName);
    unorderedEntries.remove(indexName);
    final IndexInternal owner = indexPerLane.remove(indexName);
    if (ordered != null)
      forgetOrderedLane(owner, ordered);
    ++laneVersion;
  }

  /** Drops one ordered lane from the identity view, and the index's entry with its last lane. */
  // The reference comparison below is the POINT of this method, not an oversight: see the block comment on it.
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  private void forgetOrderedLane(final IndexInternal owner,
      final TreeMap<ComparableKey, Map<IndexKey, IndexKey>> lane) {
    if (owner == null) {
      // A lane restored by setKeys: it was never in the identity view, and its absence is what lanesWithoutOwner
      // already accounts for. Recomputed rather than cleared, because another such lane may still be present.
      lanesWithoutOwner = indexEntries.size() > countOwnedOrderedLanes();
      return;
    }
    final List<TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> lanes = orderedLanesPerIndex.get(owner);
    if (lanes == null)
      return;

    // BY IDENTITY, never List.remove(Object) (PR #8001 review). TreeMap inherits equals() from AbstractMap, so it
    // compares by CONTENT - and two empty ones are always equal. An index can own more than one lane (a compaction
    // that renames it mid-transaction opens a second one under the new name), and the lane reaching here has just
    // been emptied, so a content-equality removal could evict the OTHER lane of the same index instead. That lane
    // would still be in indexEntries and still be replayed by commit(), but no longer reachable through the
    // identity fast path: a read-your-own-writes search would silently answer with part of the transaction's own
    // writes missing. Which is the failure mode this map is an IdentityHashMap to avoid in the first place.
    for (int i = 0; i < lanes.size(); i++)
      if (lanes.get(i) == lane) {
        lanes.remove(i);
        break;
      }

    if (lanes.isEmpty())
      orderedLanesPerIndex.remove(owner);
  }

  private int countOwnedOrderedLanes() {
    int owned = 0;
    for (final List<TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> lanes : orderedLanesPerIndex.values())
      owned += lanes.size();
    return owned;
  }

  /**
   * The name a lane's index answers to NOW: the current name of the reference captured when the lane was opened,
   * falling back to the lane's own key for lanes restored wholesale by {@link #setKeys}, which carry no reference.
   * See {@link #indexPerLane}.
   * <p>
   * The captured reference is used to find the NAME, never as the index to operate on. Those are not always the same
   * object: a wrapper index queues its entries under the index it wraps - {@code LSMTreeFullTextIndex} tokenizes text
   * and calls through to its {@code LSMTreeIndex}, which is what reaches {@code addIndexKeyLock} - while the schema
   * registers the WRAPPER under that same name. Replaying through the captured inner index instead of the registered
   * wrapper would quietly change which implementation of {@code putReplay}/{@code removeReplay},
   * {@code getAssociatedBucketId} and {@code getFileIds} the commit uses. So this fix moves only the one thing that
   * was wrong - the name being looked up - and leaves the schema the sole authority on what that name resolves to.
   * <p>
   * That also means an index dropped and re-created under the same name inside one transaction resolves to the new
   * one, exactly as it did before this fix: no behaviour of that (already ill-defined) sequence is changed here.
   * <p>
   * The {@code setKeys} fallback is not a residual hole either. {@code setKeys} is only used by
   * {@code TransactionContext.commitFromReplica}, and a replica never renames a vector index behind its own back:
   * {@code LSMVectorIndex.isCompactionAllowedOnThisNode} refuses to schedule a compaction on anything but a standalone
   * database or the current leader, and an explicit {@code COMPACT INDEX} is a DDL statement a follower forwards to
   * the leader. A follower's copy is renamed only when it adopts the component the leader shipped it, which arrives
   * through the schema update rather than concurrently with a replicated commit it is already applying.
   */
  private String laneIndexName(final String laneName) {
    final IndexInternal index = indexPerLane.get(laneName);
    return index != null ? index.getName() : laneName;
  }

  /** The index a lane belongs to, as the schema currently resolves it. See {@link #laneIndexName}. */
  private IndexInternal resolveIndex(final String laneName) {
    return (IndexInternal) database.getSchema().getIndexByName(laneIndexName(laneName));
  }

  /**
   * Whether the index a lane belongs to still exists in the schema - asked of the name the index answers to NOW, so
   * an index that renamed itself since the lane was opened is kept (issue #6105) while one dropped mid-transaction
   * (TYPE DROP) is still reported as gone.
   */
  private boolean laneIndexStillExists(final String laneName) {
    return database.getSchema().existsIndex(laneIndexName(laneName));
  }

  /**
   * How many operations {@link #addIndexKeyLock} has queued: only the difference across a call is read, to tell whether the call queued
   * any. Not {@link #getTotalEntries()}, which stays the same when an operation takes the place of another one of its key.
   */
  int getQueuedOperations() {
    return sequence;
  }

  public int getTotalEntries() {
    int total = 0;
    for (final Map<ComparableKey, Map<IndexKey, IndexKey>> entry : indexEntries.values()) {
      total += entry.values().stream().mapToInt(Map::size).sum();
    }
    for (final List<IndexKey> entry : unorderedEntries.values())
      total += entry.size();
    return total;
  }

  /**
   * Looks a lane up by its KEY, which is the name the index answered to when the lane was opened - not necessarily
   * the name it answers to now. Correct for every caller today: only {@code LSMVectorIndex} renames itself and it
   * never reaches here (the read-your-own-writes callers are {@code HashIndex}, {@code LSMTreeIndex} and
   * {@code LSMTreeIndexCursor}, none of which rename), and each of them passes its OWN unchanging name. An index
   * type that gains a rename - i.e. one that starts calling {@code LocalSchema.indexRenamed} - has to reach its
   * lane through {@link #laneIndexName} instead, or it reproduces issue #6105 here.
   */
  public int getTotalEntriesByIndex(final String indexName) {
    final List<IndexKey> unordered = unorderedEntries.get(indexName);
    if (unordered != null)
      return unordered.size();
    final Map<ComparableKey, Map<IndexKey, IndexKey>> entries = indexEntries.get(indexName);
    if (entries == null)
      return 0;
    return entries.size();
  }

  public void commit(final TransactionContext tx) {
    // REMOVE ENTRIES FOR INDEXES DROPPED DURING THE TRANSACTION (e.g. TYPE DROP)
    indexEntries.keySet().removeIf(indexName -> !laneIndexStillExists(indexName));
    unorderedEntries.keySet().removeIf(indexName -> !laneIndexStillExists(indexName));

    checkUniqueIndexKeys(tx);

    // APPEND-ONLY LANE FIRST: ITS ENTRIES CARRY NO UNIQUENESS CONSTRAINT AND REPLAY STRICTLY IN
    // INSERTION ORDER, SO A REMOVE FOLLOWED BY AN ADD ON THE SAME KEY ENDS WITH THE ADD (AND VICE
    // VERSA) WITHOUT THE TWO-PHASE REMOVE-THEN-ADD SPLIT THE ORDERED LANE NEEDS FOR ITS DEDUP MAP.
    for (final Map.Entry<String, List<IndexKey>> entry : unorderedEntries.entrySet()) {
      final IndexInternal index = resolveIndex(entry.getKey());
      final List<IndexKey> keys = entry.getValue();
      for (int i = 0; i < keys.size(); i++) {
        final IndexKey key = keys.get(i);
        if (key.operation == IndexKey.IndexKeyOperation.REMOVE)
          index.removeReplay(key.keyValues, key.rid);
        else
          index.putReplay(key.keyValues, new RID[] { key.rid });
      }
    }
    unorderedEntries.clear();

    // The RIDs whose vectors a dense vector index retires, replayed together with that index's ADDs below, in one exclusive
    // section (issue #13229): replayed here, apart from them, a search running between the two passes found neither the old vector
    // of an updated record nor its new one, and dropped a record that is in the index before and after the commit.
    Map<IndexInternal, List<RID>> vectorRemovals = null;

    for (final Map.Entry<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> entry : indexEntries.entrySet()) {
      final IndexInternal index = resolveIndex(entry.getKey());
      final Map<ComparableKey, Map<IndexKey, IndexKey>> keys = entry.getValue();

      if (index.isReplayedAsBatch()) {
        if (vectorRemovals == null)
          vectorRemovals = new IdentityHashMap<>();
        final List<RID> removed = vectorRemovals.computeIfAbsent(index, i -> new ArrayList<>());
        for (final Map<IndexKey, IndexKey> keyValueEntries : keys.values())
          for (final IndexKey key : keyValueEntries.values()) {
            if (key.operation == IndexKey.IndexKeyOperation.REMOVE) {
              removed.add(key.rid);
              if (key.oldRid != null && !key.oldRid.equals(key.rid))
                removed.add(key.oldRid);
            } else if (key.operation == IndexKey.IndexKeyOperation.REPLACE && key.oldRid != null)
              removed.add(key.oldRid);
          }
        continue;
      }

      for (final Map.Entry<ComparableKey, Map<IndexKey, IndexKey>> keyValueEntries : keys.entrySet()) {
        final Collection<IndexKey> values = keyValueEntries.getValue().values();
        for (final IndexKey key : values) {
          if (key.operation == IndexKey.IndexKeyOperation.ADD)
            continue;
          if (PendingIndexRemovals.removesWholeKey(key))
            // EVERY ENTRY OF THE KEY, THE RIDS THE ENTRY NAMES INCLUDED: THE ADD OF A REPLACE IS REPLAYED BY THE PASS BELOW (issue #14356)
            index.removeReplay(key.keyValues, null);
          else if (key.operation == IndexKey.IndexKeyOperation.REMOVE) {
            index.removeReplay(key.keyValues, key.rid);
            if (key.oldRid != null && !key.oldRid.equals(key.rid))
              // THE REMOVE DISPLACED A REPLACE: THE COMMITTED ENTRY IT WAS REPLACING MUST GO TOO (issue #8961)
              index.removeReplay(key.keyValues, key.oldRid);
          } else if (key.oldRid != null)
            // REMOVE THE OLD RID THAT WAS REPLACED BY A NEW ONE IN THE SAME BUCKET
            index.removeReplay(key.keyValues, key.oldRid);
        }
      }
    }

    // SECOND PASS over indexEntries, and it handles only the ADDs. Every REMOVE of a non-vector index was already
    // replayed through index.removeReplay() by the pass above; those of a dense vector index were collected there and
    // are replayed by replayRemovalsAndBatch() BEFORE its ADDs, which is why the vector batch below can skip a RID
    // whose last entry is a REMOVE without leaving it untombstoned: the tombstone happens, and skipping only avoids
    // adding it straight back (PR #8001 review asked for this to be said here rather than only at the skip itself).
    //
    // Per dense vector index, the winning entry per RID across ALL of that index's lanes. Identity-keyed for the
    // same reason the lane map is: which index a batch belongs to is a question about the object.
    final Map<IndexInternal, Map<RID, IndexKey>> vectorBatches = new IdentityHashMap<>();

    for (final Map.Entry<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> entry : indexEntries.entrySet()) {
      final IndexInternal index = resolveIndex(entry.getKey());
      final Map<ComparableKey, Map<IndexKey, IndexKey>> keys = entry.getValue();

      // Batch optimization for vector indexes (issue #3864): collect all ADD operations
      // and process them in a single putBatch call with one lock acquisition.
      //
      // Accumulated ACROSS LANES and flushed after this loop, not per lane (PR #8001 review). One index can own
      // more than one lane - it renames itself when a compaction swaps in the component file it is named after, and
      // the next write opens a lane under the new name (issue #6105) - so a record rewritten either side of that
      // rename has an entry in each. Deduplicating per lane would then hand putBatch one winner from each, which is
      // the very thing this dedup exists to prevent: the record indexed under two of the embeddings it held.
      if (index.isReplayedAsBatch()) {
        // merge, not putAll: a later lane's entry only wins if it was written later, which is the whole point.
        final Map<RID, IndexKey> batch = vectorBatches.computeIfAbsent(index, i -> new LinkedHashMap<>());
        for (final Map.Entry<RID, IndexKey> winner : lastWritePerRidOf(keys).entrySet())
          batch.merge(winner.getKey(), winner.getValue(),
              (previous, current) -> current.sequence > previous.sequence ? current : previous);
        continue;
      }

      for (final Map.Entry<ComparableKey, Map<IndexKey, IndexKey>> keyValueEntries : keys.entrySet()) {
        final Collection<IndexKey> values = keyValueEntries.getValue().values();

        if (values.size() > 1) {
          // BATCH MODE. USE SET TO SKIP DUPLICATES
          final Set<RID> rids2Insert = new LinkedHashSet<>(values.size());

          for (final IndexKey key : values) {
            if (key.operation == IndexKey.IndexKeyOperation.ADD ||
                key.operation == IndexKey.IndexKeyOperation.REPLACE)
              rids2Insert.add(key.rid);
          }

          if (!rids2Insert.isEmpty()) {
            final RID[] rids = new RID[rids2Insert.size()];
            rids2Insert.toArray(rids);
            index.putReplay(keyValueEntries.getKey().values, rids);
          }

        } else {
          for (final IndexKey key : values) {
            if (key.operation == IndexKey.IndexKeyOperation.ADD ||
                key.operation == IndexKey.IndexKeyOperation.REPLACE)
              index.putReplay(key.keyValues, new RID[] { key.rid });
          }
        }
      }
    }

    // ONE embedding per record, and the LAST one written is the one the record holds (issue #7971).
    //
    // A dense vector index keeps a single live vector per RID - remove() tombstones every vector id the RID
    // resolves to - so several ADDs for one RID are not several entries to insert, they are one entry written
    // several times inside this transaction. Replaying them all persists a vector id per rewrite, leaves the
    // record indexed under every embedding it ever held during the transaction, and lets the ComparableVector
    // order of the TreeMap being walked - a hash of the vector's contents - decide which of them a search ranks it
    // by. The write-order stamp is what turns that back into "the last write wins": the survivor is chosen by WHEN
    // it was queued, not by where its key sorted, nor by which lane it landed in.
    // Through putBatch unconditionally, including a lane carrying a single entry - which took putReplay directly
    // before the cross-lane accumulation above made that distinction unrepresentable. Measured rather than assumed
    // (PR #8001 review asked for it): 20k single-row transactions against a 128-dimension index run in 684 ms
    // through putBatch and 685 ms through a putReplay fast path, i.e. the two ArrayLists and the map entry cost
    // nothing measurable next to the page write and WAL append each row already pays for.
    for (final Map.Entry<IndexInternal, Map<RID, IndexKey>> batch : vectorBatches.entrySet()) {
      final Map<RID, IndexKey> winners = batch.getValue();
      final List<RID> removed = vectorRemovals != null ? vectorRemovals.get(batch.getKey()) : null;

      final List<Object[]> batchKeys = new ArrayList<>(winners.size());
      final List<RID> batchRids = new ArrayList<>(winners.size());
      for (final IndexKey key : winners.values()) {
        if (key.operation == IndexKey.IndexKeyOperation.REMOVE)
          // The transaction's last word on this RID was a removal, replayed with the removals of this index.
          // Re-adding it here is what made a record deleted after being added come back (PR #8001 review).
          continue;
        batchKeys.add(key.keyValues);
        batchRids.add(key.rid);
      }
      batch.getKey().replayRemovalsAndBatch(removed != null ? removed : List.of(), batchKeys, batchRids);
    }

    indexEntries.clear();
    indexPerLane.clear();
    orderedLanesPerIndex.clear();
    lanesWithoutOwner = false;
    sequence = 0;
    ++laneVersion;
    if (cachedViews != null)
      cachedViews.clear();
  }

  /**
   * The LAST entry written for each RID within one lane, whatever it was. Merged across the lanes of one index by
   * {@link #commit(TransactionContext)}, which is where "last write wins" actually has to hold.
   * <p>
   * {@code REMOVE} entries are weighed in, not filtered out (PR #8001 review). The commit replays every
   * {@code REMOVE} before any {@code ADD}, so a removal cancels an addition only by DISPLACING it in the per-key
   * map - which requires the two to share a {@code ComparableKey}. They usually do, because
   * {@code LSMVectorIndex.removalKey()} queues the vector being retired. When it cannot - the caller had no usable
   * old value and the removal rides the placeholder - they do not, and a pass that considered only
   * {@code ADD}/{@code REPLACE} would re-add a RID the transaction had deleted. Keeping the last entry of ANY kind
   * and letting the caller drop a RID whose last word was a removal answers that without depending on the keys
   * lining up.
   */
  private static Map<RID, IndexKey> lastWritePerRidOf(final Map<ComparableKey, Map<IndexKey, IndexKey>> keys) {
    final Map<RID, IndexKey> winners = new LinkedHashMap<>(keys.size());
    for (final Map.Entry<ComparableKey, Map<IndexKey, IndexKey>> keyValueEntries : keys.entrySet())
      for (final IndexKey key : keyValueEntries.getValue().values())
        winners.merge(key.rid, key, (previous, current) -> current.sequence > previous.sequence ? current : previous);
    return winners;
  }

  /**
   * Whether an entry is queued for an index with a component file among {@code indexFileIds} (issue #10588). Exactly that index's
   * entries: {@link #addFilesToLock} adds the files of the siblings of a UNIQUE index too, for the cross-bucket check, so it cannot
   * tell the entries of one sub-index from those of the next.
   */
  public boolean hasEntriesInFiles(final Collection<Integer> indexFileIds) {
    for (final String indexName : indexEntries.keySet())
      if (laneHasFiles(indexName, indexFileIds))
        return true;
    for (final String indexName : unorderedEntries.keySet())
      if (laneHasFiles(indexName, indexFileIds))
        return true;
    return false;
  }

  private boolean laneHasFiles(final String indexName, final Collection<Integer> indexFileIds) {
    if (!laneIndexStillExists(indexName))
      return false;
    for (final int fileId : resolveIndex(indexName).getFileIds())
      if (indexFileIds.contains(fileId))
        return true;
    return false;
  }

  public void addFilesToLock(final IntHashSet modifiedFiles) {
    final Schema schema = database.getSchema();

    final Set<Index> lockedIndexes = new HashSet<>(indexEntries.size() + unorderedEntries.size());

    final List<String> indexNames = new ArrayList<>(indexEntries.size() + unorderedEntries.size());
    indexNames.addAll(indexEntries.keySet());
    indexNames.addAll(unorderedEntries.keySet());

    for (final String indexName : indexNames) {
      if (!laneIndexStillExists(indexName))
        // INDEX WAS DROPPED DURING THE TRANSACTION (e.g. TYPE DROP), SKIP IT
        continue;

      final IndexInternal index = resolveIndex(indexName);

      if (!lockedIndexes.add(index))
        // ALREADY IN THE SET
        continue;

      // getFileIds (plural), not getFileId: a multi-file index (e.g. LSMVectorIndex with its companion
      // graph file) writes pages into ALL its component files during the transaction; omitting one lets its
      // pages pass the commit version checks without the file lock held (#4937).
      for (final int indexFileId : index.getFileIds())
        modifiedFiles.add(indexFileId);

      // Lock only the data bucket this index entry belongs to (not all buckets of the type).
      // Guard against -1, returned by composite (TypeIndex) or metadata-less indexes, which is not a valid file id.
      final int associatedBucketId = index.getAssociatedBucketId();

      if (index.isUnique()) {
        // Cross-bucket uniqueness is serialised through the per-bucket index file locks below.
        if (associatedBucketId >= 0)
          modifiedFiles.add(associatedBucketId);

        // Only the UNIQUE indexes of the type need the all-buckets fan-out (#5499). A unique index is
        // partitioned by the record's bucket, so a colliding key can sit in ANY bucket's sub-index and
        // checkUniqueIndexKeys has to read the whole polymorphic TypeIndex - exactly the set locked here -
        // for the check to be atomic against a concurrent inserter. A NOTUNIQUE sibling enforces no such
        // cross-bucket invariant and is never read by that check; the only sub-index it can WRITE is its
        // own, and that one is already covered by the getFileIds() call above, which runs for every index
        // this transaction registered an entry for. Locking the siblings too multiplied the per-commit lock
        // set by the number of indexes on the type - 6 indexes x 32 buckets = 192 exclusive locks to insert
        // one edge in the report that surfaced this - and serialised every writer against every other one
        // regardless of which keys or buckets they touched.
        //
        // A MANUAL index has no type to fan out over (#5765): it is the only index holding its keys, and its own
        // files are already in the set above. Reading getTypeName() as a type name threw a NullPointerException
        // here, so a unique manual index could not commit a single entry.
        final String typeName = index.getTypeName();
        if (typeName != null) {
          final DocumentType type = schema.getType(typeName);
          for (final TypeIndex typeIndex : type.getAllIndexes(true))
            if (typeIndex.isUniqueIfPresent())
              for (final IndexInternal idx : typeIndex.getIndexesOnBuckets())
                modifiedFiles.add(idx.getFileId());
        }
      } else if (associatedBucketId >= 0)
        modifiedFiles.add(associatedBucketId);
    }
  }

  public Map<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> toMap() {
    return indexEntries;
  }

  public void setKeys(final Map<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> keysTx) {
    statementJournalBroken = statementJournal;
    indexEntries = keysTx;
    // These lanes carry no index reference, so they cannot be resolved by identity: getIndexKeyLanes falls back to
    // the by-name walk while any of them is present (issue #7967).
    orderedLanesPerIndex.clear();
    lanesWithoutOwner = !keysTx.isEmpty();
    ++laneVersion;
  }

  public boolean isEmpty() {
    return indexEntries.isEmpty() && unorderedEntries.isEmpty();
  }

  /**
   * The entries of ONE key of an ordered lane. Most keys hold a single entry (always on a unique index, and on a
   * non-unique one unless several records share the key in the same transaction), and the map lives until commit, so it
   * is sized for that: a 2-slot table instead of the default 16, which a young collection would copy again and again
   * for every pending key of a large transaction (#10661). A second entry grows it as usual.
   */
  private static Map<IndexKey, IndexKey> newKeyEntries() {
    return new HashMap<>(2);
  }

  /**
   * Queues an index change for the commit.
   *
   * @return whether the lanes hold one entry more: false when the change took the place of one queued earlier, or needs none
   */
  public boolean addIndexKeyLock(final IndexInternal index, IndexKey.IndexKeyOperation operation, final Object[] keysValues,
      final RID rid) {
    if (index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.SKIP && LSMTreeIndexAbstract.isKeyNull(keysValues))
      // NULL VALUES AND SKIP NUL VALUES
      return false;

    final String indexName = index.getName();

    if (!index.isTransactionKeyOrderRequired()) {
      // APPEND-ONLY LANE: NO KEY ORDERING, NO PER-KEY DEDUP. REPLAY ORDER == INSERTION ORDER.
      List<IndexKey> lane = unorderedEntries.get(indexName);
      if (lane == null) {
        // Checked once per index per transaction, not per entry: duplicated-key detection reads the
        // key-ordered map back, so an index that skips it cannot enforce uniqueness.
        if (index.isUnique())
          throw new IllegalStateException("Unique index '" + indexName
              + "' cannot opt out of the key-ordered transaction map: duplicated-key detection reads it back");
        lane = new ArrayList<>();
        unorderedEntries.put(indexName, lane);
        // Recorded once per lane, at creation, not once per key: the lane belongs to THIS index whatever it ends up
        // being called by commit time (issue #6105).
        indexPerLane.put(indexName, index);
      }
      lane.add(new IndexKey(false, operation, keysValues, rid, sequence++));
      ++laneVersion;
      journalAppend(indexName, lane);
      return true;
    }

    TreeMap<ComparableKey, Map<IndexKey, IndexKey>> keys = indexEntries.get(indexName);

    final ComparableKey k = new ComparableKey(keysValues);
    IndexKey v = new IndexKey(index.isUnique(), operation, keysValues, rid, sequence++);
    boolean addKeptByRemove = false;

    Map<IndexKey, IndexKey> values;
    if (keys == null) {
      keys = new TreeMap<>(); // ORDERED TO KEEP INSERTION ORDER
      indexEntries.put(indexName, keys);
      // See the sibling call in the append-only branch above (issue #6105).
      indexPerLane.put(indexName, index);
      // ...and the same lane reachable by the index itself, which is how a reader finds it in O(1) (issue #7967).
      orderedLanesPerIndex.computeIfAbsent(index, i -> new ArrayList<>(2)).add(keys);

      values = newKeyEntries();
      keys.put(k, values);
    } else {
      // ONE TRAVERSAL OF THE TREE (get() + put() WALKED IT TWICE FOR A KEY NOT SEEN YET, A COMPARISON PER LEVEL EACH), AND THE
      // PER-KEY MAP IS ALLOCATED ONLY WHEN THE KEY IS NEW: A REPEATED KEY (NON-UNIQUE INDEX, REMOVE + ADD) ALLOCATES NOTHING HERE.
      // THE SIZE TELLS A NEW KEY FROM AN EXISTING ONE WITHOUT ASSUMING AN EXISTING PER-KEY MAP IS NEVER EMPTY
      final int keysBefore = keys.size();
      values = keys.computeIfAbsent(k, NEW_KEY_ENTRIES);
      if (keys.size() == keysBefore) {
        // EXISTING KEY: RECONCILE WITH THE ENTRY ALREADY QUEUED FOR IT
        if (v.operation == IndexKey.IndexKeyOperation.ADD) {
          if (index.isUnique() && !LSMTreeIndexAbstract.isKeyNull(keysValues)) {
            // CHECK IMMEDIATELY (INSTEAD OF AT COMMIT TIME) FOR DUPLICATED KEY IN CASE 2 ENTRIES WITH THE SAME KEY ARE SAVED IN TX.
            // Skip duplicate check for NULL keys - SQL standard: NULL != NULL (multiple NULLs allowed in unique index)
            // A pending REPLACE is a claim on the key exactly like an ADD: it is the ADD of a record that took the key over from
            // its committed holder (REMOVE A, ADD B). Treating only an ADD as a claim let a second record's ADD displace B's
            // REPLACE in the one-entry-per-key map, so the commit indexed one record while two held the key (issue #10265)
            final IndexKey entry = values.get(v);
            if (entry != null && entry.operation != IndexKey.IndexKeyOperation.REMOVE && !entry.rid.equals(rid))
              throw new DuplicatedKeyException(indexName, Arrays.toString(keysValues), entry.rid);

            // REPLACE EXISTENT WITH THIS
            v.operation = IndexKey.IndexKeyOperation.REPLACE;
            if (entry != null) {
              if (entry.operation == IndexKey.IndexKeyOperation.REMOVE) {
                // SAVE THE OLD RID SO IT CAN BE PROPERLY REMOVED FROM THE PERSISTED INDEX AT COMMIT TIME. A REMOVE THAT
                // DISPLACED A REPLACE ALREADY CARRIES THE COMMITTED RID (REMOVE A, ADD B, REMOVE B, ADD C: issue #8961)
                v.oldRid = entry.oldRid != null ? entry.oldRid : entry.rid;
                // A REMOVE OF THE WHOLE KEY NAMES NO HOLDER: THE COMMIT REMOVES THE KEY, AND THE UNIQUE CHECK LETS THE ADD TAKE IT
                // (issue #14356)
                v.wholeKeyRemoved = PendingIndexRemovals.removesWholeKey(entry);
              } else if (entry.operation == IndexKey.IndexKeyOperation.REPLACE) {
                // PROPAGATE THE OLD RID FROM THE PREVIOUS REPLACE OPERATION (e.g. REMOVE → ADD → ADD)
                v.oldRid = entry.oldRid;
                v.wholeKeyRemoved = entry.wholeKeyRemoved;
              }
            }
          } else {
            // A NON-UNIQUE KEY (or an all-null one, which is exempt from uniqueness) IS TRACKED PER RID, SO THIS ADD IS WHAT
            // RETIRES A REMOVE OF THE VERY SAME (KEY, RID): A RECORD WHOSE KEY WENT AWAY AND CAME BACK IN THE TRANSACTION
            // (issue #10269). KEEPING ONLY THE ADD WOULD REPLAY A PUT OF AN ENTRY THE INDEX ALREADY HOLDS, AND AN INDEX THAT
            // APPENDS A RID WITHOUT ASKING IF IT IS THERE (THE HASH ONE) THEN LISTS THE RECORD TWICE: THE LATER DELETE OR KEY
            // CHANGE REMOVES ONE ENTRY AND LEAVES THE OTHER UNDER A KEY THE RECORD NO LONGER HOLDS. A REPLACE OF ITS OWN RID
            // REPLAYS EXACTLY "REMOVE THE ENTRY, THEN PUT IT", WHICH LEAVES ONE WHETHER OR NOT THE COMMITTED INDEX HELD IT, AND
            // THE READS ALREADY HIDE THE OLD RID OF A REPLACE (PendingIndexRemovals).
            final IndexKey entry = values.get(v);
            if (entry != null && entry.operation == IndexKey.IndexKeyOperation.REMOVE) {
              v.operation = IndexKey.IndexKeyOperation.REPLACE;
              v.oldRid = rid;
            }
          }
        } else if (v.operation == IndexKey.IndexKeyOperation.REMOVE) {
          if (index.isUnique() && !LSMTreeIndexAbstract.isKeyNull(keysValues)) {
            // THE REMOVE DISPLACES A REPLACE: KEEP THE COMMITTED RID THE REPLACE WAS GOING TO REMOVE, OR NOTHING LEFT IN THE
            // TRANSACTION REMOVES IT FROM THE PERSISTED INDEX (issue #8961)
            final IndexKey entry = values.get(v);
            if (entry != null && entry.operation == IndexKey.IndexKeyOperation.REPLACE && entry.oldRid != null)
              v.oldRid = entry.oldRid;

            if (rid != null && entry != null && entry.operation != IndexKey.IndexKeyOperation.REMOVE && !entry.rid.equals(rid)) {
              // #8983: ADD B, then REMOVE A on the same key - two records swapping keys, the ADD queued first. A unique index
              // keeps one entry per key, so storing the REMOVE would displace the ADD and the new holder of the key would
              // never be indexed. Keep the ADD as a REPLACE that also removes the committed holder A. A REMOVE OF THE WHOLE KEY
              // (rid null) names no record to swap with: it displaces the ADD, which is the removal of what this transaction put
              v = new IndexKey(true, IndexKey.IndexKeyOperation.REPLACE, entry.keyValues, entry.rid, v.sequence);
              // A unique key has one committed holder, so an existing REPLACE's oldRid and this REMOVE's rid are the same record
              v.oldRid = entry.oldRid != null ? entry.oldRid : rid;
              // the unique check below already ran when the ADD was queued
              addKeptByRemove = true;
            }

            // THE KEY HOLDS ONE ENTRY, SO THIS ONE TAKES OVER THE REMOVAL OF THE WHOLE KEY FROM THE ENTRY IT DISPLACES: NAMING A RECORD
            // AFTER IT DOES NOT NARROW IT BACK TO THAT RECORD (issue #14356)
            if (entry != null && PendingIndexRemovals.removesWholeKey(entry))
              v.wholeKeyRemoved = true;

          } else if (rid == null)
            // A NON-UNIQUE KEY (or an all-null one, which is exempt from uniqueness) IS TRACKED PER RID: THE REMOVE OF THE WHOLE KEY IS AN
            // ENTRY OF ITS OWN AND DISPLACES NONE OF THOSE THIS TRANSACTION PUT
            cancelPendingEntriesOfKey(indexName, keys, k, values);
        }
      }
    }

    if (!addKeptByRemove && index.isUnique() && !LSMTreeIndexAbstract.isKeyNull(keysValues) &&
        (v.operation == IndexKey.IndexKeyOperation.ADD || v.operation == IndexKey.IndexKeyOperation.REPLACE)) {
      // CHECK FOR UNIQUE ON OTHER SUB-INDEXES
      // Skip duplicate check for NULL keys - SQL standard: NULL != NULL (multiple NULLs allowed in unique index)
      final TypeIndex typeIndex = index.getTypeIndex();
      if (typeIndex != null) {
        for (final Index idx : typeIndex.getIndexesByKeys(keysValues)) {
          final TreeMap<ComparableKey, Map<IndexKey, IndexKey>> entries = indexEntries.get(idx.getName());
          if (entries != null) {
            final Map<IndexKey, IndexKey> otherIndexValues = entries.get(k);
            if (otherIndexValues != null)
              for (final IndexKey e : otherIndexValues.values()) {
                // a REPLACE in another bucket's sub-index is a live claim too, same as in the same-lane check above (issue #10265)
                if (e.operation != IndexKey.IndexKeyOperation.REMOVE && !e.rid.equals(rid))
                  throw new DuplicatedKeyException(indexName, Arrays.toString(keysValues), e.rid);
                // REPLACE EXISTENT WITH THIS
                v.operation = IndexKey.IndexKeyOperation.REPLACE;
              }
          }
        }
      }
    }

    // A REPLACE kept by a REMOVE is the ADD that was asked when it was queued
    if (earlyUniqueCheck && !addKeptByRemove && index.isUnique() && !LSMTreeIndexAbstract.isKeyNull(keysValues)
        && (v.operation == IndexKey.IndexKeyOperation.ADD || v.operation == IndexKey.IndexKeyOperation.REPLACE))
      checkKeyIsFreeInCommittedIndex(index, k, v);

    final IndexKey displaced = values.put(v, v);
    ++laneVersion;
    journalPut(indexName, keys, k, values, v, displaced);
    return displaced == null;
  }

  /**
   * Turns every ADD and REPLACE this transaction queued under a key tracked per RID into the REMOVE of its RID, because the removal of
   * the whole key being queued takes them back (issue #14356). The commit replays every REMOVE before any ADD, so an ADD left standing
   * would come back after the removal, and the reads of the transaction answer it too. Each change is journalled like a displacement,
   * so a statement or record taken back restores the ADD.
   */
  private void cancelPendingEntriesOfKey(final String indexName, final TreeMap<ComparableKey, Map<IndexKey, IndexKey>> keys,
      final ComparableKey k, final Map<IndexKey, IndexKey> values) {
    // setValue() replaces the entry in place, which the map contract allows while iterating: no copy of the entries is needed
    for (final Map.Entry<IndexKey, IndexKey> pendingEntry : values.entrySet()) {
      final IndexKey pending = pendingEntry.getValue();
      if (pending.rid == null || pending.operation == IndexKey.IndexKeyOperation.REMOVE)
        continue;
      final IndexKey removal = new IndexKey(pending.unique, IndexKey.IndexKeyOperation.REMOVE, pending.keyValues, pending.rid, sequence++);
      // a REPLACE retired a committed RID before this ADD: the removal still owes it
      removal.oldRid = pending.oldRid;
      pendingEntry.setValue(removal);
      ++laneVersion;
      journalPut(indexName, keys, k, values, removal, pending);
    }
  }

  /**
   * Starts journalling what the next {@code addIndexKeyLock} calls add, so {@link #undoRecordChanges()} can take
   * them back. Always paired with {@link #disarmRecordUndo()} in a {@code finally}: see {@link #recordUndo}.
   * <p>
   * Not re-entrant, and does not need to be. The one caller indexes ONE record between the two calls, on the
   * thread the transaction is bound to, and nothing it invokes indexes another.
   */
  public void armRecordUndo() {
    if (recordUndoSize < 0)
      recordUndoSize = 0;
    recordUndoMark = recordUndoSize;
  }

  /** Stops journalling and drops what was journalled, unless a statement journals too: its entries stay. Idempotent. */
  public void disarmRecordUndo() {
    if (statementJournal)
      recordUndoMark = recordUndoSize;
    else
      recordUndoSize = -1;
  }

  /**
   * Takes back every index entry journalled since {@link #armRecordUndo()}, restoring the map to the state it was
   * in - the displaced entries included - and leaving no empty lane behind, so {@code isEmpty()} and
   * {@code addFilesToLock} answer as though the record had never been indexed.
   */
  public void undoRecordChanges() {
    undoJournalDownTo(recordUndoMark);
  }

  /**
   * Starts journalling what the statement that begins now queues, so {@link #undoStatementChanges(int)} can take it back (issue
   * #10346). One statement at a time, like the transaction's savepoint it belongs to.
   *
   * @param limit how many entries the journal may hold: past it the journal is dropped and {@link #isStatementJournalIntact()} turns
   *              false, so a bulk statement does not hold an entry per key
   * @return the position of the journal to hand back to {@link #undoStatementChanges(int)}
   */
  public int beginStatementJournal(final int limit) {
    statementJournalLimit = limit;
    statementJournal = true;
    statementJournalBroken = false;
    if (recordUndoSize < 0)
      recordUndoSize = 0;
    recordUndoMark = recordUndoSize;
    return recordUndoSize;
  }

  /** How many entries the statement has journalled since {@link #beginStatementJournal()} returned {@code mark}. */
  public int getStatementJournalSize(final int mark) {
    return recordUndoSize - mark;
  }

  /** Whether the statement journal still describes the lanes: false once a lane it points at was dropped or replaced. */
  public boolean isStatementJournalIntact() {
    return !statementJournalBroken;
  }

  /**
   * Takes back every index entry the statement queued since {@link #beginStatementJournal()} returned {@code mark}, exactly as the
   * entries of one record are taken back by {@link #undoRecordChanges()}.
   */
  public void undoStatementChanges(final int mark) {
    undoJournalDownTo(mark);
  }

  /** The statement is over, taken back or not: its journal is dropped, and with it the references to the lanes it held. */
  public void endStatementJournal() {
    statementJournal = false;
    statementJournalBroken = false;
    if (recordUndoSize > 0)
      for (int i = 0; i < recordUndoSize; i++)
        recordUndo[i].clear();
    recordUndoSize = -1;
    trimRecordUndo();
  }

  /** How many holders the reusable journal keeps right now, for the test that holds {@link #trimRecordUndo()} to its bound. */
  int recordUndoHolders() {
    return recordUndoHolders;
  }

  /** How many holders the reusable journal has room for right now: what the array backing it keeps on the heap, whatever it holds. */
  int recordUndoCapacity() {
    return recordUndo.length;
  }

  /**
   * Gives back the holders a bulk statement grew the journal by. The journal is reused across the records of a statement, but a
   * statement of a few hundred records journals tens of thousands of entries, and the holders were kept for as long as the thread
   * lived: with a thread per transaction in a pool that is millions of empty holders on the heap, scanned by every collection, for a
   * depth only the largest statement ever reached. What a record needs stays, so a small statement still allocates nothing.
   */
  private void trimRecordUndo() {
    if (recordUndoHolders > RECORD_UNDO_RETAINED) {
      Arrays.fill(recordUndo, RECORD_UNDO_RETAINED, recordUndoHolders, null);
      recordUndoHolders = RECORD_UNDO_RETAINED;
    }
    // The slots too, whatever the number of holders is: a statement that went past the journal limit drops the holders of the
    // records it already indexed, which leaves few holders in an array as long as the limit
    if (recordUndo.length > RECORD_UNDO_RETAINED)
      recordUndo = Arrays.copyOf(recordUndo, RECORD_UNDO_RETAINED);
  }

  private void undoJournalDownTo(final int mark) {
    for (int i = recordUndoSize - 1; i >= mark; i--) {
      final RecordUndoEntry undo = recordUndo[i];

      if (undo.lane != null) {
        // Append-only lane: our entry is the one we appended, and nothing was displaced to restore.
        undo.lane.remove(undo.lane.size() - 1);
        if (undo.lane.isEmpty()) {
          unorderedEntries.remove(undo.indexName);
          indexPerLane.remove(undo.indexName);
        }
      } else if (undo.displaced != null)
        undo.values.put(undo.displaced, undo.displaced);
      else {
        undo.values.remove(undo.added);
        if (undo.values.isEmpty()) {
          undo.keys.remove(undo.key);
          if (undo.keys.isEmpty()) {
            indexEntries.remove(undo.indexName);
            forgetOrderedLane(indexPerLane.remove(undo.indexName), undo.keys);
          }
        }
      }
      undo.clear();
    }
    recordUndoSize = Math.max(mark, 0);
    recordUndoMark = recordUndoSize;
    // Entries went away, so any view cached over them describes lanes that no longer exist. sequence does not move
    // on this path - nothing was queued - which is exactly why the cache is keyed on laneVersion and not on it.
    ++laneVersion;
  }

  private void journalAppend(final String indexName, final List<IndexKey> lane) {
    if (recordUndoSize >= 0)
      nextUndoEntry().appended(indexName, lane);
  }

  private void journalPut(final String indexName, final TreeMap<ComparableKey, Map<IndexKey, IndexKey>> keys,
      final ComparableKey key, final Map<IndexKey, IndexKey> values, final IndexKey added, final IndexKey displaced) {
    if (recordUndoSize >= 0)
      nextUndoEntry().ordered(indexName, keys, key, values, added, displaced);
  }

  /** The next holder of the reused journal, growing the list only the first time that depth is reached. */
  private RecordUndoEntry nextUndoEntry() {
    if (statementJournal && recordUndoSize >= statementJournalLimit)
      abandonStatementJournal();
    if (recordUndoSize == recordUndoHolders) {
      if (recordUndoHolders == recordUndo.length)
        // Below the bound the array doubles up to it and never past it, so a statement that stays inside the bound leaves an array
        // trimRecordUndo() has nothing to give back from
        recordUndo = Arrays.copyOf(recordUndo, recordUndoHolders < RECORD_UNDO_RETAINED ?
            Math.min(RECORD_UNDO_RETAINED, Math.max(16, recordUndoHolders * 2)) : recordUndoHolders + (recordUndoHolders >> 1));
      recordUndo[recordUndoHolders++] = new RecordUndoEntry();
    }
    return recordUndo[recordUndoSize++];
  }

  /**
   * The statement queued more than the journal may hold: the entries of the records already indexed are dropped, and the statement
   * can no longer be taken back. What the record being indexed right now queued is kept, because a duplicated key takes that back
   * on its own.
   */
  private void abandonStatementJournal() {
    for (int i = 0; i < recordUndoMark; i++)
      recordUndo[i].clear();
    if (recordUndoMark > 0) {
      // The holders of the records already indexed go, and the slots they leave are released with the array when the statement ends
      System.arraycopy(recordUndo, recordUndoMark, recordUndo, 0, recordUndoHolders - recordUndoMark);
      Arrays.fill(recordUndo, recordUndoHolders - recordUndoMark, recordUndoHolders, null);
      recordUndoHolders -= recordUndoMark;
      recordUndoSize -= recordUndoMark;
      recordUndoMark = 0;
    }
    statementJournal = false;
    statementJournalBroken = true;
  }

  public void reset() {
    earlyUniqueCheck = false;
    indexEntries.clear();
    unorderedEntries.clear();
    indexPerLane.clear();
    orderedLanesPerIndex.clear();
    lanesWithoutOwner = false;
    sequence = 0;
    ++laneVersion;
    if (cachedViews != null)
      cachedViews.clear();
    // The holders stay - they are the reusable journal - but not the maps and keys they point at, which the
    // three clears above have just made garbage.
    for (int i = 0; i < recordUndoHolders; i++)
      recordUndo[i].clear();
    recordUndoSize = -1;
    trimRecordUndo();
    statementJournal = false;
    statementJournalBroken = false;
  }

  /** Looks a lane up by its KEY, with the same caveat as {@link #getTotalEntriesByIndex}. */
  public TreeMap<ComparableKey, Map<IndexKey, IndexKey>> getIndexKeys(final String indexName) {
    return indexEntries.get(indexName);
  }

  /**
   * Every lane belonging to {@code index}, in the order {@link #commit(TransactionContext)} replays them - regardless of the names
   * those lanes were opened under (issue #7378).
   * <p>
   * A lane is keyed by the name the index answered to when its FIRST entry was queued, and an {@code LSM_VECTOR}
   * index renames itself when a compaction swaps in the component file it is named after. That compaction runs on
   * the async executor, so it can land mid-transaction - which is issue #6105 on the write side, and is why
   * {@link #indexPerLane} remembers the index rather than the name.
   * <p>
   * It also means one index can own MORE THAN ONE lane. {@code addIndexKeyLock} opens a fresh lane whenever
   * {@code index.getName()} is a name this transaction has not seen, so a transaction that writes, is renamed
   * under it, and writes again leaves two lanes for one index - one under each name. {@link #commit(TransactionContext)} replays
   * both, because it resolves every lane through {@link #laneIndexName}. A reader that stopped at the first
   * match would see only one of them and would answer a search with part of the transaction's own writes
   * missing, which is precisely the defect the overlay in {@code LSMVectorIndex} exists to close. So this returns
   * all of them.
   * <p>
   * The walk is over {@link #indexEntries} and not over {@code indexPerLane}: the former is a
   * {@link LinkedHashMap} in lane-creation order, which is the order {@code commit()} replays in and therefore
   * the order a reader has to merge in for "the last write to a RID wins" to mean the same thing on both sides.
   * {@code indexPerLane} is a {@link HashMap} and its iteration order says nothing.
   * <p>
   * Cost is one hash lookup per lane this transaction has opened - O(1) for the ordinary transaction that has
   * touched one index, O(distinct indexes touched) for one that has touched several, and it is paid even when the
   * answer is empty. See issue #7967.
   *
   * @return the lanes, in replay order; empty when this transaction has queued nothing for {@code index}
   */
  public List<TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> getIndexKeyLanes(final IndexInternal index) {
    if (!lanesWithoutOwner) {
      // One hash lookup, whatever this transaction has written to and however many names this index has answered
      // to (issue #7967). Registered lane by lane as they are opened, so the answer is the identical set the walk
      // below produces - and the empty answer, which is what every search from a transaction that never touched
      // this index gets, costs the same lookup rather than a scan of every other index's lanes.
      final List<TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> lanes = orderedLanesPerIndex.get(index);
      return lanes == null ? List.of() : lanes;
    }

    // A lane restored wholesale by setKeys is present: it carries no index reference, so identity cannot find it
    // and the by-name rule laneIndexName applies is the only one that can. Unreachable today - setKeys is only
    // used by commitFromReplica, whose status is never BEGUN - but the two must not drift.
    List<TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> lanes = null;

    for (final Map.Entry<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> lane : indexEntries.entrySet()) {
      final IndexInternal owner = indexPerLane.get(lane.getKey());
      if (owner == null ? !lane.getKey().equals(index.getName()) : owner != index)
        continue;

      if (lanes == null)
        lanes = new ArrayList<>(2);
      lanes.add(lane.getValue());
    }

    return lanes == null ? List.of() : lanes;
  }

  /**
   * The read-your-own-writes view this transaction last built for {@code index}, or {@code null} when it has none
   * or the lanes have changed since (issue #7967).
   * <p>
   * Building that view costs one pass over everything the transaction has queued for the index plus a conversion
   * per pending row, and the search paths rebuilt it from scratch on EVERY search - so a transaction that ingests
   * and queries in turn paid its whole write set again per query. The view is a pure function of the lanes, so it
   * stays valid for exactly as long as they do not change, and {@link #laneVersion} moves on every change that
   * could alter it: an entry queued, an entry taken back, a lane dropped, the whole set replaced. A view returned
   * here is therefore the same object the caller would have rebuilt, never an older one.
   * <p>
   * Typed as {@code Object} on purpose. What the view IS belongs to the index that builds it - this class holds
   * it for the lifetime of a version and looks at nothing inside it - and the alternative is to widen an
   * index-internal type into this package to name it.
   */
  public Object cachedIndexView(final IndexInternal index) {
    if (cachedViews == null || cachedViewVersion != laneVersion)
      return null;
    return cachedViews.get(index);
  }

  /**
   * Remembers {@code view} as {@code index}'s read-your-own-writes view of the lanes AS THEY STAND NOW. Discarded
   * by the next change to them. See {@link #cachedIndexView}.
   * <p>
   * A {@code null} view - "this transaction has written nothing to this index" - is worth caching too, and is in
   * fact the answer most worth caching: it is the one a search from a transaction busy with OTHER indexes gets,
   * over and over. {@link #NO_VIEW} stands in for it, because a null value in the map is indistinguishable from an
   * absent key.
   */
  public void cacheIndexView(final IndexInternal index, final Object view) {
    if (cachedViews == null)
      cachedViews = new IdentityHashMap<>();
    else if (cachedViewVersion != laneVersion)
      cachedViews.clear();
    cachedViewVersion = laneVersion;
    cachedViews.put(index, view == null ? NO_VIEW : view);
  }

  /**
   * The append-only lane of an index that opted out of the key-ordered map, in the order its entries were queued -
   * which is the order {@link #commit(TransactionContext)} replays them in, and therefore the order anything reading its own writes
   * back has to apply them in (issue #7966).
   * <p>
   * Returned live rather than copied: the caller is the transaction's own thread, the only thread that can append
   * to it, and a sparse-vector search resolves this once per query over a lane that holds one entry per non-zero
   * dimension written. Same lookup-by-KEY caveat as {@link #getTotalEntriesByIndex}, and for the same reason it
   * does not bite: {@code LSM_SPARSE_VECTOR} is the only index on this lane and it never renames itself.
   *
   * @return the lane, or {@code null} when this transaction has queued nothing for that index
   */
  public List<IndexKey> getUnorderedIndexKeys(final String indexName) {
    return unorderedEntries.get(indexName);
  }

  /**
   * Called at commit time in the middle of the lock to avoid concurrent insertion of the same key.
   *
   * @return true when the check repaired the index (it removed a dangling entry), which writes into the pages of a bucket index while
   * the commit runs: a {@link TypeIndex.KeyProbe} snapshot of them taken before or after that write no longer describes them
   */
  private boolean checkUniqueIndexKeys(final Index idx, final TypeIndex.KeyProbe probe, final IndexKey key,
      final TxDeletedKeys deletedKeys) {
    if (idx != null) {
      // NEARLY EVERY KEY IS NEW: ASK THE PAGES WHETHER ANY BUCKET INDEX HOLDS IT BEFORE BUILDING AN ANSWER FOR IT
      if (probe != null && probe.holdsNoEntryFor(key.keyValues))
        return false;

      // #5662: try-with-resources - the cursor stops after at most two entries, so it is never drained
      try (final IndexCursor found = idx.get(key.keyValues, 2)) {
        if (!found.hasNext())
          return false;

        final Identifiable firstEntry = found.next();
        int totalEntries = 1;
        if (found.hasNext())
          ++totalEntries;

        if (found.hasNext() || (totalEntries == 1 && !firstEntry.equals(key.rid))) {
          // idx is the uniqueness scope the removals of the transaction are collected by (uniquenessScopeOf)
          final KeyRemovals deleted = deletedKeys.of(idx, key.keyValues);
          if (deleted != null && deleted.takesOff(firstEntry.getIdentity()))
            // DELETED IN TX
            return false;

          // PROBE THE EXISTING RECORD: IF IT IS THERE, THE KEY IS A REAL DUPLICATE; OTHERWISE THE INDEX ENTRY IS DANGLING (e.g. it
          // points to a record or bucket that no longer exists - see issue #4501) AND MUST BE REPAIRED INSTEAD OF FAILING THE WRITE.
          if (isLiveRecord(firstEntry.getIdentity()))
            throw claimedKeyRefusal(idx, key, firstEntry.getIdentity(), deleted);

          // INDEX DIRTY: THE RECORD WAS DELETED OR ITS BUCKET IS GONE, REMOVE THE DANGLING ENTRY TO FIX THE INDEX
          LogManager.instance()
              .log(this, Level.WARNING,
                  "Found entry in index '%s' with key %s pointing to the missing record %s. Removing the dangling entry to repair the index.",
                  idx.getName(), Arrays.toString(key.keyValues), firstEntry.getIdentity());

          idx.remove(key.keyValues, firstEntry.getIdentity());
          return true;
        }
      }
    }
    return false;
  }

  /**
   * The refusal of a key that a committed record holds while this transaction claims it (issue #14071). It is a duplicate, unless
   * this transaction takes the same key off a record in the same commit ({@code removedByThisTransaction}): the committed index no
   * longer holds the key under that record, so a concurrent transaction that committed first changed or deleted it and gave the key
   * to the record found here. The removal this transaction queued was based on a state that no longer exists, which is a conflict
   * with that commit, and the retryable one: a retry reads the new state, where the key is the other record's. A key that was never
   * a key of this transaction's records stays a duplicate.
   */
  private static RuntimeException claimedKeyRefusal(final Index idx, final IndexKey key, final RID holder,
      final KeyRemovals removedByThisTransaction) {
    // a removal of the whole key that did not free it for the holder (another bucket of the type) names no record: a duplicate
    final Set<RID> named = removedByThisTransaction != null ? removedByThisTransaction.namedRecords() : null;
    if (named != null)
      return new ConcurrentModificationException(
          "The key " + Arrays.toString(key.keyValues) + " of the unique index '" + idx.getName() + "' that this transaction takes off "
              + named + " is held by " + holder
              + ", to which a concurrent transaction gave it since this transaction read the record it removes. Please retry the operation");
    return new DuplicatedKeyException(idx.getName(), Arrays.toString(key.keyValues), holder);
  }

  /**
   * The index the uniqueness of {@code index} is checked across: all the buckets of its type, and its sub-types. Null when the type
   * has no index on these properties.
   */
  private Index uniqueCheckIndexOf(final IndexInternal index, final TypeIndex typeIndex) {
    // THE TYPE INDEX THE ENTRY BELONGS TO IS THE SEARCH SPACE (#12724): a sub type holds a bucket index for the index it declares and one
    // for each it inherits, and (type name, properties) resolves to one of them - the sub type's own - for all, so the entries of an
    // inherited UNIQUE index were checked against an index that does not cover the bucket of the type declaring it
    if (typeIndex != null)
      return typeIndex;
    // A MANUAL index has no type (#5765): nothing else indexes its keys, so it IS the whole search space and the
    // polymorphic lookup has nothing to widen it to. Resolving getTypeName() as a type name threw a
    // NullPointerException here, which is where a unique manual index failed to commit its first entry.
    if (index.getTypeName() == null)
      return index;
    return database.getSchema().getType(index.getTypeName()).getPolymorphicIndexByProperties(index.getPropertyNames());
  }

  /**
   * Tells whether a record still lives at {@code rid} in the CURRENT COMMITTED state, ignoring what this
   * transaction's own (possibly older) image of that page shows. Used to tell a genuinely dangling index entry from
   * one this transaction simply cannot see yet (#5279).
   */
  private boolean existsInCommittedState(final RID rid) {
    return database.getSchema().getFileByIdIfExists(rid.getBucketId()) instanceof LocalBucket bucket//
        && bucket.existsRecordInCommittedPage(rid);
  }

  /**
   * The bucket indexes, among those the uniqueness of {@code index} is checked across, that may hold entries an older build wrote under
   * the old spelling of a list or a number (issues #12160 and #12233, {@link LSMTreeIndex#mayHoldLegacyKeys()}), or null when none
   * does: an index this build created or rebuilt holds canonical keys only, and its commits pay nothing for the old spellings.
   */
  private List<LSMTreeIndex> indexesWithLegacyKeys(final IndexInternal index) {
    if (!(index instanceof LSMTreeIndex))
      return null;
    // the type index the entry belongs to, not the one (type name, properties) resolves to: see checkUniqueIndexKeys (#12724)
    final TypeIndex ownTypeIndex = index.getTypeIndex();
    final TypeIndex typeIndex = ownTypeIndex != null ?
        ownTypeIndex :
        index.getTypeName() == null ?
            null :
            database.getSchema().getType(index.getTypeName()).getPolymorphicIndexByProperties(index.getPropertyNames());
    final IndexInternal[] indexes = typeIndex != null ? typeIndex.getIndexesOnBuckets() : new IndexInternal[] { index };
    List<LSMTreeIndex> withLegacyKeys = null;
    for (final IndexInternal bucketIndex : indexes)
      if (bucketIndex instanceof LSMTreeIndex lsmIndex && lsmIndex.mayHoldLegacyKeys()) {
        if (withLegacyKeys == null)
          withLegacyKeys = new ArrayList<>(indexes.length);
        withLegacyKeys.add(lsmIndex);
      }
    return withLegacyKeys;
  }

  /**
   * The uniqueness of a list or number key on a property nothing declares, checked under the text an older build keyed the value
   * by too (issues #12160 and #12233): the entries such a build wrote keep that text until the index is rebuilt, so the check on the
   * canonical key alone let a copy of an old value in. A holder found under the old text is a duplicate only when it holds this
   * value: the old text of a list or a number is also the key of a STRING spelled the same way, which is another value.
   * <p>
   * Cost, paid only while an index of the type may hold such entries: one record load per unique STRING key starting with a bracket,
   * a sign or a digit, to learn whether its record holds a list or a number ({@link LSMTreeIndex#legacyKeysOf}), plus one per holder
   * found under the old text. Every other key pays nothing, and {@code REBUILD INDEX} ends the cost for good.
   *
   * @param withLegacyKeys the indexes that may hold such entries, {@link #indexesWithLegacyKeys}
   */
  private void checkUniqueLegacyKeys(final LSMTreeIndex index, final IndexKey key, final List<LSMTreeIndex> withLegacyKeys) {
    final Object[] legacyKeys = index.legacyKeysOf(key.keyValues, key.rid);
    if (legacyKeys == null)
      return;
    for (final LSMTreeIndex lsmIndex : withLegacyKeys) {
      // the entries as stored: a lookup of the old text as a key drops the holders of the old spelling, which are the ones wanted
      // here. A holder this transaction deleted no longer holds the value
      try (final IndexCursor found = lsmIndex.getStored(legacyKeys)) {
        while (found.hasNext()) {
          final RID holder = found.next().getIdentity();
          if (!holder.equals(key.rid) && index.holdsKey(holder, key.keyValues)) {
            final TypeIndex typeIndex = index.getTypeIndex();
            throw new DuplicatedKeyException(typeIndex != null ? typeIndex.getName() : index.getName(), Arrays.toString(key.keyValues),
                holder);
          }
        }
      }
    }
  }

  /**
   * The uniqueness of a number past 2^53 on a property nothing declares (issue #16337): an integer and the FLOAT holding the same number
   * are one value, and the index can keep them under two texts, so the check on the key alone let both in. The other text is read in the
   * committed index and in the entries this transaction queued, and a record found there is a duplicate only when the number it holds is
   * the same: that text is also the one of another integer. A record this transaction deleted or changed no longer holds it.
   * <p>
   * Costs a look at the length of each key; one more lookup for the few numbers that have two texts, and the load of the two records
   * when the other text has an entry.
   *
   * @param probe answers cheaply that the committed index has no entry for a key, null to ask the index itself
   */
  private void checkUniqueEqualNumbers(final TypeIndex index, final TypeIndex.KeyProbe probe, final IndexKey key) {
    final List<Object[]> otherKeys = index.equalNumberStoredKeys(key.keyValues);
    if (otherKeys == null)
      return;
    for (int i = 0; i < otherKeys.size(); i++) {
      final Object[] otherKey = otherKeys.get(i);
      if (probe == null || !probe.holdsNoEntryFor(otherKey))
        try (final IndexCursor found = index.get(otherKey, -1)) {
          while (found.hasNext())
            refuseEqualNumber(index, key, otherKey, found.next().getIdentity());
        }

      final ComparableKey comparableKey = new ComparableKey(otherKey);
      for (final Map.Entry<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> lane : indexEntries.entrySet()) {
        final Map<IndexKey, IndexKey> pending = lane.getValue().get(comparableKey);
        if (pending == null || uniquenessScopeOf(resolveIndex(lane.getKey())) != index)
          continue;
        for (final IndexKey entry : pending.values())
          if (entry.operation != IndexKey.IndexKeyOperation.REMOVE)
            refuseEqualNumber(index, key, otherKey, entry.rid);
      }
    }
  }

  private static void refuseEqualNumber(final TypeIndex index, final IndexKey key, final Object[] otherKey, final RID holder) {
    if (!holder.equals(key.rid) && index.holdEqualNumbers(key.rid, key.keyValues, holder, otherKey))
      throw new DuplicatedKeyException(index.getName(), Arrays.toString(key.keyValues), holder);
  }

  /**
   * Checks unique indexes integrity. Since a type index is composed by multiple bucket indexes, the deleted keys are first collected across all the indexes.
   * <p>
   * The check reads the committed state, whatever the isolation level of {@code tx} ({@link TransactionContext#releaseSnapshot()}),
   * and the file locks of the commit keep the indexes it reads unchanged until it ends.
   */
  private void checkUniqueIndexKeys(final TransactionContext tx) {
    // WALKED ONLY WHEN A KEY IS FOUND IN THE INDEX: A COMMIT OF NEW KEYS NEVER NEEDS IT
    final TxDeletedKeys deletedKeys = new TxDeletedKeys();
    // one probe per type index for the whole commit: the pages it probes are not written by anyone else until the commit ends
    final Map<Index, TypeIndex.KeyProbe> probes = new IdentityHashMap<>();
    // ...except by this check itself, when it repairs a dangling entry: the write lands in the mutable page in place, so a snapshot of
    // that page holds a stale entry count (and entries shifted past it). Bucket indexes are shared across type indexes (#12724), so
    // after a repair, rare by nature, every key left in the commit goes through get()
    boolean probing = true;

    for (final Map.Entry<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> indexEntries : indexEntries.entrySet()) {
      final IndexInternal index = resolveIndex(indexEntries.getKey());
      if (index.isUnique() && !isUniqueCheckDeferred(index)) {
        // BEFORE THE FIRST PAGE THE CHECK READS (#14899). A commit that touches no unique index keeps its snapshot
        tx.releaseSnapshot();
        final TypeIndex typeIndex = index.getTypeIndex();
        // once per index and commit: null, and no cost per key, unless an index of the type was written by an older build
        final List<LSMTreeIndex> withLegacyKeys = indexesWithLegacyKeys(index);
        // once per index and commit, not per key: the lookup of the type and its index by properties
        final Index uniqueCheckIndex = uniqueCheckIndexOf(index, typeIndex);
        // once per index and commit: null, and no cost per key, unless the index keys a property nothing declares
        final TypeIndex equalNumbersIndex = uniqueCheckIndex instanceof final TypeIndex checked && checked.mayHoldEqualNumbersApart() ?
            checked :
            null;
        TypeIndex.KeyProbe probe = null;
        if (probing && uniqueCheckIndex instanceof final TypeIndex uniqueCheckTypeIndex)
          probe = probes.computeIfAbsent(uniqueCheckIndex, k -> uniqueCheckTypeIndex.newKeyProbe());

        final Map<ComparableKey, Map<IndexKey, IndexKey>> txEntriesPerIndex = indexEntries.getValue();
        for (final Map.Entry<ComparableKey, Map<IndexKey, IndexKey>> txEntriesPerKey : txEntriesPerIndex.entrySet()) {
          final Map<IndexKey, IndexKey> valuesPerKey = txEntriesPerKey.getValue();

          for (final IndexKey entry : valuesPerKey.values()) {
            if (entry.operation == IndexKey.IndexKeyOperation.ADD || entry.operation == IndexKey.IndexKeyOperation.REPLACE) {
              // Skip uniqueness check for NULL keys - SQL standard: NULL != NULL (multiple NULLs allowed in unique index)
              if (LSMTreeIndexAbstract.isKeyNull(entry.keyValues))
                continue;
              if (checkUniqueIndexKeys(uniqueCheckIndex, probe, entry, deletedKeys) && probing) {
                probing = false;
                probe = null;
                probes.clear();
              }
              if (withLegacyKeys != null)
                checkUniqueLegacyKeys((LSMTreeIndex) index, entry, withLegacyKeys);
              if (equalNumbersIndex != null)
                checkUniqueEqualNumbers(equalNumbersIndex, probe, entry);
            }
          }
        }
      }
    }
  }

  /**
   * Whether the build that is populating this index checks it once, when it has finished, instead of every commit looking each key
   * up in the index it is filling (issue #10349). That lookup walks every page written so far and nothing compacts an index while it
   * is built, so a build of a large type took time with the square of its record count. The build owns the database write lock, so
   * no other transaction commits to the index until its own pass has run.
   */
  private boolean isUniqueCheckDeferred(final IndexInternal index) {
    // The type DECLARING the index, not the type owning the bucket (#12724): a super type's index has a bucket index in each sub type
    // bucket, named after the sub type, so asking the bucket's type left the build of a super type's index checking every commit to a
    // sub type bucket against the index it was filling, and the build of a polymorphic type stayed quadratic
    final TypeIndex typeIndex = index.getTypeIndex();
    final String typeName = typeIndex != null ? typeIndex.getTypeName() : index.getTypeName();
    return typeName != null && database.getSchema().getType(typeName) instanceof LocalDocumentType type
        && type.isUniqueCheckDeferred(index.getPropertyNames());
  }

  /** The keys this transaction takes off, {@link #getTxDeletedEntries()}, collected at the first question about one. */
  private final class TxDeletedKeys {
    private Map<Index, Map<ComparableKey, KeyRemovals>> deletedKeys;

    /** What this transaction takes off {@code keyValues} in the uniqueness scope ({@link #uniquenessScopeOf}), or null when nothing. */
    KeyRemovals of(final Index uniquenessScope, final Object[] keyValues) {
      if (deletedKeys == null)
        deletedKeys = getTxDeletedEntries();
      final Map<ComparableKey, KeyRemovals> deletedEntries = deletedKeys.get(uniquenessScope);
      return deletedEntries != null ? deletedEntries.get(new ComparableKey(keyValues)) : null;
    }
  }

  private Map<Index, Map<ComparableKey, KeyRemovals>> getTxDeletedEntries() {
    // GET ANY DELETED OPERATION FIRST. BY IDENTITY: THE QUESTION IS WHICH INDEX OBJECT THE KEYS ARE UNIQUE ACROSS
    final Map<Index, Map<ComparableKey, KeyRemovals>> deletedKeys = new IdentityHashMap<>();

    for (final Map.Entry<String, TreeMap<ComparableKey, Map<IndexKey, IndexKey>>> indexEntries : indexEntries.entrySet()) {
      final IndexInternal index = resolveIndex(indexEntries.getKey());
      if (index.isUnique()) {
        final Map<ComparableKey, Map<IndexKey, IndexKey>> txEntriesPerIndex = indexEntries.getValue();
        Map<ComparableKey, KeyRemovals> entries = null;
        for (final Map.Entry<ComparableKey, Map<IndexKey, IndexKey>> txEntriesPerKey : txEntriesPerIndex.entrySet()) {
          // EVERY RID THE TRANSACTION TAKES OFF THE KEY, NOT ONE OF THEM: the same key can carry several removals in
          // different buckets' sub-indexes - the committed holder's, and that of a record that claimed the key in this
          // transaction and gave it back. Keeping only the last one seen let the uncommitted record's stand for the
          // key, and the committed holder's real removal was then refused as a duplicate (issue #10265)
          for (final IndexKey value : txEntriesPerKey.getValue().values()) {
            if (value.operation == IndexKey.IndexKeyOperation.ADD)
              continue;
            if (entries == null)
              entries = deletedKeys.computeIfAbsent(uniquenessScopeOf(index), k -> new HashMap<>());
            final ComparableKey key = new ComparableKey(value.keyValues);
            final KeyRemovals collected = KeyRemovals.collect(entries.get(key), value, index);
            if (collected != null)
              entries.put(key, collected);
          }
        }
      }
    }
    return deletedKeys;
  }
}
