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
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.PageManager;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.logging.Level;

import static com.arcadedb.query.sql.executor.GetValueFromIndexEntryStep.awaitPublicationBeforeReread;

/**
 * Decides, for the entries of an index search read one at a time, which records are rows although commits land while they are read: the
 * records served, the entries a commit took from a key, the key read again for them, and the place an ordered read is resumed from. It
 * holds no cursor. The reader hands it each entry and asks it for the row.
 * <ul>
 *   <li>A <b>point lookup</b> ({@link #startKey}, {@link #pointLookupRow}, issue #9902) serves a record for the key it holds only.</li>
 *   <li>An <b>ordered read</b> ({@link #orderedRow}), whose entries come in the order the statement asks for with no sort after it,
 *   serves a record at the position of the whole key it holds only: SQL (issue #16020) and openCypher (issue #16288).</li>
 * </ul>
 * Nothing is checked and nothing is read again while no commit publishes: a row costs two volatile reads, and its address in an array.
 *
 * @param <R> what the reader serves for a record
 */
final class IndexEntryStream<R> {
  // The key of a point lookup's streaming path before the first entry: no key, not even null
  private static final Object NO_KEY              = new Object();
  /**
   * How many times the streaming path reads one key again for the entries commits took from it (#9902). Each read is one more
   * pass over the key's entries, owed only to commits that deleted or moved records of THIS key while it was being read, so the
   * bound only matters for a key rewritten faster than it can be read: past it, the entries lost last are not looked for again.
   * A record that holds the key the whole time is never one of them: it is in the entries the lookup read, and passes its check.
   */
  private static final int    MAX_REREADS_PER_KEY = 8;
  /**
   * How many records the streaming path of a point lookup remembers it served of one key (#9902), about 6 MB at most: enough
   * for any key a consumer pulls whole in practice, and a bound on what a statement holds for a key of millions of entries.
   * What it served is what a read of the key again must not serve twice, so past the bound the key is not read again: entries
   * a commit takes from it are counted as unsettled instead (PROFILE shows them, a WARNING says so once per execution). No record
   * is served for a key it does not hold, and a record that holds the key the whole time is still served; the record that
   * replaced a deleted one may be missed, and an {@code IN} that lists the key twice serves the records past the bound twice, as
   * an {@code IN} with a repeated value did before #9902.
   */
  static final int            MAX_TRACKED_RIDS_PER_KEY = 1 << 18;
  // The served set of the previous key is cleared for the next one up to this size, and replaced past it
  private static final int    MAX_REUSED_SERVED_SET    = 64;
  /**
   * How many times one ordered read reopens the index after the last key served (issue #16020). Each time costs what opening the search
   * costs, and is owed to a record a commit moved to another key of the search while it was being read, so the bound only matters for a
   * search rewritten faster than it can be read. Past it an entry whose record holds another key is dropped and counted as unsettled:
   * the rows stay in order and none comes twice, the record may be missed.
   */
  static final int            MAX_RESUMES          = 64;

  private final DatabaseInternal      database;
  private final Search<R>             search;
  /** Whether the entries are of an ordered read, rather than of a point lookup. */
  private       boolean               ordered;
  // The key being read. Kept for the whole read, not on the page of rows syncPull() returns: a page ends
  // where the consumer stops pulling, not where a key does, and what was served of a key must outlive it
  private Object                      streamKey      = NO_KEY;
  // The records served for the key: so a read of the key again serves only what was not served yet. An ordered read (#16020) keeps the
  // ones it served of every key: a commit can move any of them ahead, where a read resumed on the current pages meets it again
  private RidHashSet                  servedOfKey;
  // Past MAX_TRACKED_RIDS_PER_KEY: servedOfKey no longer holds every record served of the key
  private boolean                     servedOverflow;
  // Entries the key lost since it was last read again
  private int                         pendingLosses;
  // One of them was lost to a record that took its slot, see loseReplacedEntry()
  private boolean                     replacedOfKey;
  // An entry of the key lost its record to a commit: the key is read again once its entries run out
  private boolean                     keyLostEntries;
  private int                         rereadsOfKey;
  // The entries the key holds now that were not served yet, and the publication sequence they were read at
  private ArrayDeque<RID>             rereadCandidates;
  private long                        rereadSequence;
  // The key of the last row it served, null before the first: where it is resumed
  private Object[]                    lastServedKey;
  private int                         resumes;
  // The records an ordered read served before the first commit that overlapped it, in the order served: only appended to, and put in
  // servedOfKey the first time a record is looked for there, so a read no commit overlaps never fills a hash set
  private int[]                       servedBuckets;
  private long[]                      servedPositions;
  private int                         servedCount;
  // Under REPEATABLE_READ: the records the read was resumed for although their page was pinned before. The index is as new as their
  // page from then on, so another key on them means that the page is the older of the two, which no read of the index changes
  private RidHashSet                  resumedFor;
  // What reconciling cost, for PROFILE and the tests
  private long                        verifiedRows;
  private long                        lostEntries;
  private long                        keyRereads;
  private long                        rereadEntries;
  private long                        unsettledEntries;
  // The entries a point lookup lost: their record is not there (or no longer holds the key), so the page it was looked for in is
  // released under REPEATABLE_READ before the lookup is read again. Only these pages: the others hold what earlier statements of the
  // transaction read (#14558). Allocated by the first loss
  private RidHashSet                  staleRids;

  IndexEntryStream(final DatabaseInternal database, final Search<R> search) {
    this.database = database;
    this.search = search;
  }

  /** Whether the entries are of an ordered read, told before the first of them is handed over. */
  void setOrdered(final boolean ordered) {
    this.ordered = ordered;
  }

  /** The entries of the key read again are being served: {@link #nextRereadRow} answers the next one. */
  boolean isRereading() {
    return rereadCandidates != null;
  }

  /** Whether the key being read lost entries to a commit: {@link #startReread} once its entries run out. */
  boolean hasLostEntries() {
    return keyLostEntries;
  }

  /** The key being read lost entries and {@code key} is another one: what replaced them comes before it. */
  boolean hasLostEntriesBefore(final Object key) {
    return keyLostEntries && !FetchFromIndexStep.sameKey(key, streamKey);
  }

  /** The key the entries read now belong to. */
  Object currentKey() {
    return streamKey;
  }

  /** Forgets the key being read and what it lost, for a lookup that starts over. */
  void forgetKey() {
    streamKey = NO_KEY;
    keyLostEntries = false;
    pendingLosses = 0;
    clearStale();
  }

  long getVerifiedRows() {
    return verifiedRows;
  }

  long getLostEntries() {
    return lostEntries;
  }

  long getKeyRereads() {
    return keyRereads;
  }

  long getRereadEntries() {
    return rereadEntries;
  }

  long getUnsettledEntries() {
    return unsettledEntries;
  }

  int getResumes() {
    return resumes;
  }

  int getTrackedStaleRids() {
    return staleRids == null ? 0 : staleRids.size();
  }

  /** Starts serving the entries of another key of a point lookup. */
  void startKey(final Object key) {
    streamKey = key;
    // A set grown for a large key is dropped rather than cleared: clearing costs its whole capacity, once per key
    if (servedOfKey == null || servedOfKey.size() > MAX_REUSED_SERVED_SET)
      servedOfKey = new RidHashSet(16);
    else
      servedOfKey.clear();
    servedOverflow = false;
    keyLostEntries = false;
    pendingLosses = 0;
    replacedOfKey = false;
    if (staleRids != null)
      staleRids.clear();
    rereadsOfKey = 0;
  }

  /**
   * The row of an entry of a point lookup that holds too many entries to be loaded against one committed state (#9369), or null
   * when there is none to serve now (#9902). The row is served as loaded when no commit published since the lookup read its
   * entries, which is the common case and costs one volatile read. When one did, the commit may have deleted the record, moved it
   * to another key or given its slot to another record, and the row is served only if its record holds the key: a check of the
   * record alone, whatever the commit touched elsewhere. An entry that fails it is set aside, and the key is read again once,
   * when its entries run out, to serve what the key holds then and was not served yet: the record that replaced a deleted one,
   * say. Nothing is materialised up front and no lock is taken, so the work follows the rows the consumer pulls, not the size of
   * the key.
   */
  R pointLookupRow(final RID rid) {
    // Several entries of a key can name one record only when a lookup repeats the key (an IN listing it twice)
    if (servedOfKey.contains(rid))
      return null;
    final R row = search.load(rid);
    if (noCommitSince(search.entriesSequence())) {
      if (row != null) {
        if (!search.readsOlderPins() || mayHoldKey(row, streamKey))
          return served(row, rid);
        // The entry is of an index page this transaction pinned before the slot was given to another record (#15998)
        loseReplacedEntry();
        return null;
      }
      if (!isRepeatableRead()) {
        // The entry and the records are one committed state: the index names a record that does not exist
        LogManager.instance().log(this, Level.WARNING, "Record %s not found. Skip it from the result set", null, rid);
        return null;
      }
      // Under REPEATABLE_READ the page the record was looked for in may be one this transaction pinned before the record existed
    } else if (row != null && holdsKey(row, streamKey))
      return served(row, rid);
    loseEntry(rid);
    return null;
  }

  /**
   * Notes a served record of the key, unique index or not: a lookup of a prefix of a composite unique key is one key with many
   * entries, and a read of it again must not serve them twice.
   */
  private R served(final R row, final RID rid) {
    if (!servedOverflow) {
      if (servedOfKey.size() >= search.trackedRidsPerKey())
        servedOverflow = true;
      else
        servedOfKey.add(rid);
    }
    return row;
  }

  /**
   * The row of an entry of a read whose order is the ORDER BY of the statement (issue #16020), or null when there is none to serve now.
   * Served as loaded when no commit published since the entries were read. When one did, the record is a row at this position only if it
   * holds the WHOLE key of the entry: the commit may have moved it to another key, or given the slot of a deleted record to a new one.
   * Then:
   * <ul>
   *   <li>a record that is gone, or that the search no longer finds, is an entry its key lost: the key is read again once its entries run
   *   out, before the next key, and serves the record that replaced it (#9902);</li>
   *   <li>a record the search finds under another key has its place elsewhere: the index is reopened after the last key served, see
   *   {@link #resumeOrDrop}.</li>
   * </ul>
   * A record is served once, also when a commit moves it ahead of the read after that. One a commit moves behind the last key served
   * before the read reached it is not served: its place has passed.
   */
  R orderedRow(final RID rid, final Object[] key, final WorkGuard guard) {
    // A read resumed from the last key served meets the entries of that key again
    if (resumes > 0 && wasServedInOrder(rid))
      return null;
    final TransactionContext tx = database.getTransactionIfExists();
    // The page this load pins may be older than the index while a commit publishes: known apart from the ones earlier reads pinned
    final int mark = tx != null && tx.isRepeatableRead() && !isOneState() ?
        tx.beginPinRecording() :
        TransactionContext.NOT_RECORDING;
    try {
      final R row = search.load(rid);
      if (isOneState()) {
        if (row != null)
          return servedInOrder(row, rid, key);
        if (!isRepeatableRead()) {
          LogManager.instance().log(this, Level.WARNING, "Record %s not found. Skip it from the result set", null, rid);
          return null;
        }
      }
      if (wasServedInOrder(rid))
        return null;
      if (row == null) {
        startOrderedKey(key);
        loseEntry(rid);
        return null;
      }
      return checkedOrderedRow(row, rid, key, tx, mark, guard);
    } finally {
      if (tx != null)
        tx.endPinRecording(mark);
    }
  }

  /** The row when its record holds the whole key of the entry. Otherwise null, the entry being settled as {@link #orderedRow} tells. */
  private R checkedOrderedRow(final R row, final RID rid, final Object[] key, final TransactionContext tx, final int mark,
      final WorkGuard guard) {
    ++verifiedRows;
    final Document record = search.recordOf(row);
    if (record == null || search.mayHoldEntryKey(record, key))
      return servedInOrder(row, rid, key);

    // Only a page this very load pinned: the others may hold what an earlier statement read (#14558)
    final boolean pageReleased = tx != null && tx.releasePinsSince(mark) > 0;
    if (search.isFoundBySearch(record, key))
      resumeOrDrop(rid, pageReleased, guard);
    else {
      startOrderedKey(key);
      loseReplacedEntry();
    }
    return null;
  }

  /** Notes a row of an ordered read as served, and its key as the place to resume the read from. */
  R servedInOrder(final R row, final RID rid, final Object[] key) {
    lastServedKey = key;
    remember(rid);
    return row;
  }

  /** Notes a record as served, for {@link #wasServedInOrder}. */
  void remember(final RID rid) {
    if (servedOfKey != null)
      served(null, rid);
    else if (servedCount >= search.trackedRidsPerKey())
      servedOverflow = true;
    else {
      if (servedBuckets == null) {
        servedBuckets = new int[256];
        servedPositions = new long[256];
      } else if (servedCount == servedBuckets.length) {
        servedBuckets = Arrays.copyOf(servedBuckets, servedCount * 2);
        servedPositions = Arrays.copyOf(servedPositions, servedCount * 2);
      }
      servedBuckets[servedCount] = rid.getBucketId();
      servedPositions[servedCount++] = rid.getPosition();
    }
  }

  /** Whether an ordered read served the record already, under whatever key. */
  boolean wasServedInOrder(final RID rid) {
    if (servedOfKey == null) {
      servedOfKey = new RidHashSet(servedCount * 2);
      for (int i = 0; i < servedCount; i++)
        servedOfKey.add(servedBuckets[i], servedPositions[i]);
      servedBuckets = null;
      servedPositions = null;
      servedCount = 0;
    }
    return servedOfKey.contains(rid);
  }

  /** The key the entries lost from now on belong to: {@link #startKey} for an ordered read, which keeps the records served so far. */
  private void startOrderedKey(final Object[] key) {
    if (FetchFromIndexStep.sameKey(key, streamKey))
      return;
    streamKey = key;
    rereadsOfKey = 0;
  }

  /**
   * Reopens the index of an ordered read after the last key served, on the current pages, for a record that the search finds under
   * another key than the one of its entry (issue #16020): the read goes on in the direction of the scan and meets the record at its own
   * place, if that is still ahead. The entries of the last key come again and the ones served are passed over.
   * <p>
   * The entry is dropped instead, counted as unsettled, when the read was resumed {@link #MAX_RESUMES} times already, when it served more
   * records than are remembered ({@link #MAX_TRACKED_RIDS_PER_KEY}: one of them could come twice), and when the page of the record is
   * one a REPEATABLE_READ transaction pinned before the index was read: a read of the index again would only find the same.
   */
  private void resumeOrDrop(final RID rid, final boolean pageReleased, final WorkGuard guard) {
    if (resumes >= search.maxResumes() || servedOverflow || isRepeatableRead() && !pageReleased && !firstResumeFor(rid)) {
      ++lostEntries;
      // servedOfKey is there: orderedRow asked wasServedInOrder for this record
      if (unsettledEntries++ == 0)
        LogManager.instance().log(this, Level.WARNING, "Ordered read of index '%s' dropped record %s, which a concurrent commit moved to "
                + "another key (index reopened %d times, %d records served): the answer is in order but may miss records written during "
                + "the query (logged once per execution, PROFILE counts every such entry)", null, search.indexName(), rid, resumes,
            servedOfKey.size());
      return;
    }
    ++resumes;
    guard.check();
    // the commit may still be publishing the pages of the index
    awaitPublicationBeforeReread(database.getPageManager(), guard);
    unpinStale();
    unpinIndex();
    search.resumeFrom(lastServedKey);
    // the entries lost and not looked for yet are of the last key served or after it: the resumed read meets what replaced them
    rereadCandidates = null;
    keyLostEntries = false;
    replacedOfKey = false;
    pendingLosses = 0;
  }

  private boolean firstResumeFor(final RID rid) {
    if (resumedFor == null)
      resumedFor = new RidHashSet(16);
    return resumedFor.add(rid);
  }

  private boolean holdsKey(final R row, final Object key) {
    ++verifiedRows;
    final Document record = search.recordOf(row);
    return record != null && search.isKeyOf(record, key);
  }

  /** {@link #holdsKey} for a row no commit overlapped, true as well when its record cannot tell (#15998). */
  boolean mayHoldKey(final R row, final Object key) {
    ++verifiedRows;
    final Document record = search.recordOf(row);
    return record == null || search.mayBeKeyOf(record, key);
  }

  /**
   * {@link #loseEntry} for an entry whose record holds another key while no commit overlapped the read (#15998): the index is the stale
   * side, so its pages are released before the key is read again. The page of the record is not: an earlier statement may have read it
   * (#14558).
   */
  private void loseReplacedEntry() {
    keyLostEntries = true;
    replacedOfKey = true;
    ++lostEntries;
    ++pendingLosses;
  }

  private void loseEntry(final RID rid) {
    keyLostEntries = true;
    ++lostEntries;
    ++pendingLosses;
    // Its page is released under REPEATABLE_READ before the key is read again, which is never once the key is too large to track
    // (see startReread): up to the bound the served records are, then no more are remembered and the key is flagged the same way
    if (!servedOverflow) {
      markStale(rid);
      if (staleRids != null && staleRids.size() >= search.trackedRidsPerKey())
        servedOverflow = true;
    }
  }

  /** Notes the record whose page a REPEATABLE_READ transaction releases before the lookup is read again. Nothing at any other level. */
  void markStale(final RID rid) {
    if (!isRepeatableRead())
      return;
    if (staleRids == null)
      staleRids = new RidHashSet(16);
    staleRids.add(rid);
  }

  /**
   * Reads the key of the stream again, for the entries a commit took from it (#9902): the candidates are the entries the key holds
   * now that were not served yet. Waits for a commit that is publishing to finish first, so the replacement of a record found
   * deleted - published by the same commit, maybe on a page not put in the cache yet - is among them. Index entries only: the
   * records are loaded one at a time as the consumer pulls them, see {@link #nextRereadRow}.
   *
   * @return false when the key is not read again: it was read again too many times already ({@link #MAX_REREADS_PER_KEY}), or
   * served too many records to tell which ones a read again must skip ({@link #MAX_TRACKED_RIDS_PER_KEY}). The entries lost are
   * then counted as unsettled
   */
  boolean startReread(final WorkGuard guard) {
    keyLostEntries = false;
    if (rereadsOfKey >= MAX_REREADS_PER_KEY || servedOverflow) {
      LogManager.instance().log(this, Level.FINE, "Key %s of index '%s' lost %d entries to commits while it was read and is not read "
              + "again (read again %d times, %d records served): the records that replaced them are not looked for", null, streamKey,
          search.indexName(), pendingLosses, rereadsOfKey, servedOfKey.size());
      // unsettledEntries is still 0 only the first time: one WARNING per execution, however many keys give up
      if (unsettledEntries == 0 && pendingLosses > 0)
        LogManager.instance().log(this, Level.WARNING, "Point lookup on index '%s' lost entries of key %s to concurrent commits and "
                + "did not look for the records that replaced them (key read again %d times, %d records served): the answer may "
                + "miss records written during the query (logged once per execution, PROFILE counts every such entry)", null,
            search.indexName(), streamKey, rereadsOfKey, servedOfKey.size());
      unsettledEntries += pendingLosses;
      pendingLosses = 0;
      if (staleRids != null)
        staleRids.clear();
      return false;
    }
    pendingLosses = 0;
    ++rereadsOfKey;
    ++keyRereads;

    final PageManager pageManager = database.getPageManager();
    guard.check();
    awaitPublicationBeforeReread(pageManager, guard);
    unpinStale();
    if (replacedOfKey) {
      replacedOfKey = false;
      unpinIndex();
    }
    rereadSequence = pageManager.getPublicationSequence();

    final List<RID> fresh = search.lookupKeyAgain(streamKey, guard);
    rereadCandidates = new ArrayDeque<>(fresh == null ? 0 : fresh.size());
    if (fresh != null) {
      rereadEntries += fresh.size();
      for (final RID rid : fresh)
        if (!servedOfKey.contains(rid) && search.accepts(rid))
          rereadCandidates.add(rid);
    }
    return true;
  }

  /**
   * The next row of the entries the key was read again for ({@link #isRereading}), or null when there is none now: they ran out, and the
   * key is read again once more when a commit took some of them too.
   */
  R nextRereadRow(final WorkGuard guard) {
    final R row = nextCandidate(guard);
    if (row == null) {
      rereadCandidates = null;
      if (keyLostEntries)
        // a commit took more entries while they were served: settle those too, from the key as it is now
        startReread(guard);
    }
    return row;
  }

  /**
   * The next row of the entries a key was read again for, or null once they ran out. As for the entries of the lookup, a row is
   * served as loaded when no commit published since the key was read again, and otherwise only if its record holds the key.
   */
  private R nextCandidate(final WorkGuard guard) {
    RID rid;
    while ((rid = rereadCandidates.pollFirst()) != null) {
      // a record load each, I/O: checked on every one (#9893)
      guard.check();
      if (ordered) {
        final R row = orderedRereadRow(rid, guard);
        if (row != null || rereadCandidates == null)
          return row;
        continue;
      }
      final R row = search.load(rid);
      if (noCommitSince(rereadSequence)) {
        if (row != null) {
          // Under REPEATABLE_READ the page of the record may be older than the entries just read: a record of another key is no row
          if (!isRepeatableRead() || mayHoldKey(row, streamKey))
            return served(row, rid);
        } else
          // the key and the record were read in one state: a dangling entry, not one a commit took
          LogManager.instance().log(this, Level.WARNING, "Record %s not found. Skip it from the result set", null, rid);
      } else if (row != null && holdsKey(row, streamKey))
        return served(row, rid);
      else
        loseEntry(rid);
    }
    return null;
  }

  /**
   * {@link #nextCandidate} for one entry of an ordered read (issue #16020), whose key is a whole one: a record that holds another key is
   * settled as in {@link #orderedRow}. No {@link #rereadCandidates} are left when that resumed the read.
   */
  private R orderedRereadRow(final RID rid, final WorkGuard guard) {
    final TransactionContext tx = database.getTransactionIfExists();
    final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
    try {
      R row = search.load(rid);
      if (row == null && isRepeatableRead()) {
        // the key now names a record created after this transaction pinned the page it is on (#13159): that page is read again
        tx.unpinPageOf(rid.getBucketId(), rid.getPosition());
        row = search.load(rid);
      }
      if (row != null)
        return checkedOrderedRow(row, rid, (Object[]) streamKey, tx, mark, guard);
      if (!noCommitSince(rereadSequence))
        loseEntry(rid);
      else
        LogManager.instance().log(this, Level.WARNING, "Record %s not found. Skip it from the result set", null, rid);
      return null;
    } finally {
      if (tx != null)
        tx.endPinRecording(mark);
    }
  }

  /**
   * Under REPEATABLE_READ an entry whose record is not there may name a page this transaction pinned before the record was created
   * (#13159), or an index page pinned before the record was deleted and created again (#9369). The page that lacked each lost record
   * is released, and so are the pages of the index, so the lookup is read again on the committed state. The pages of the bucket that
   * hold the other records, and every other page the transaction pinned, stay: what an earlier statement read there is the snapshot a
   * later read must repeat, and a lookup that releases it makes a second read of one record answer another value and a
   * read-modify-write that read the old one commit over the newer (#14558).
   */
  void unpinStale() {
    final RidHashSet stale = staleRids;
    if (stale != null && !stale.isEmpty() && isRepeatableRead()) {
      final TransactionContext tx = database.getTransaction();
      stale.forEach(tx::unpinPageOf);
      tx.unpinIndexFiles(search.indexFileIds());
    }
    clearStale();
  }

  /** Releases the pages of the index alone, for an entry whose record holds another key: see {@link #loseReplacedEntry}. */
  void unpinIndex() {
    if (isRepeatableRead())
      database.getTransaction().unpinIndexFiles(search.indexFileIds());
  }

  void clearStale() {
    if (staleRids != null)
      staleRids.clear();
  }

  /**
   * Whether the entries and the records loaded now are of one committed state: no commit was published since the first entry was read,
   * and the transaction held no older page then (#15998).
   */
  boolean isOneState() {
    return !search.readsOlderPins() && noCommitSince(search.entriesSequence());
  }

  private boolean noCommitSince(final long sequence) {
    return noCommitSince(database, sequence);
  }

  /** True when no commit published since {@code sequence} was sampled, nor was publishing then. */
  static boolean noCommitSince(final DatabaseInternal database, final long sequence) {
    return (sequence & 1) == 0 && database.getPageManager().getPublicationSequence() == sequence;
  }

  private boolean isRepeatableRead() {
    return isRepeatableRead(database);
  }

  /**
   * Whether the running transaction reads at REPEATABLE_READ: the level it began with, not the database's default (#13159), since
   * {@code begin(REPEATABLE_READ)} on a READ_COMMITTED default database pins pages all the same.
   */
  static boolean isRepeatableRead(final DatabaseInternal database) {
    final TransactionContext tx = database.getTransactionIfExists();
    return tx != null && tx.isRepeatableRead();
  }

  /** The index search whose entries are read, and how its records are loaded. */
  interface Search<R> {
    String indexName();

    Collection<Integer> indexFileIds();

    /** The publication sequence sampled before the first entry was read, since the last {@link #resumeFrom}. */
    long entriesSequence();

    /** Whether the entries and the records can be of two states with no commit since {@link #entriesSequence()} (issue #15998). */
    boolean readsOlderPins();

    /** Whether the record of an entry is to be loaded. */
    boolean accepts(RID rid);

    /** The row of a record, null when it is not there. */
    R load(RID rid);

    /** The record of a row, null for a row that is not one. */
    Document recordOf(R row);

    /** The entries a key holds now, null when it cannot be read again. */
    List<RID> lookupKeyAgain(Object key, WorkGuard guard);

    /** Whether the record is indexed under the whole key of an entry, true as well when that cannot be checked. */
    boolean mayHoldEntryKey(Document record, Object[] entryKey);

    /** Whether a record that does not hold the key of an entry is one the search finds under another key. */
    boolean isFoundBySearch(Document record, Object[] entryKey);

    /** Opens the search again from {@code entryKey} on, its entries included, in the direction it is read; null for all of it. */
    void resumeFrom(Object[] entryKey);

    /** {@link #MAX_TRACKED_RIDS_PER_KEY}, unless a test lowers it. */
    default int trackedRidsPerKey() {
      return MAX_TRACKED_RIDS_PER_KEY;
    }

    /** {@link #MAX_RESUMES}, unless a test lowers it. */
    default int maxResumes() {
      return MAX_RESUMES;
    }

    /** Whether the record is indexed under the key of a point lookup. */
    default boolean isKeyOf(final Document record, final Object key) {
      return mayHoldEntryKey(record, (Object[]) key);
    }

    /** {@link #isKeyOf}, true as well when that cannot be checked on the record. */
    default boolean mayBeKeyOf(final Document record, final Object key) {
      return mayHoldEntryKey(record, (Object[]) key);
    }
  }
}
