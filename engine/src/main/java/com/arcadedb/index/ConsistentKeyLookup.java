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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredReadEvents;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.PageManager;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.log.LogManager;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * Looks exact keys up through an index and loads their records against ONE committed state (issues #9369 and #9397).
 * <p>
 * A commit puts its pages in the read cache one at a time, and gives a freed record slot to the next record it creates, so
 * the entries of an index read before a commit and the records loaded after it do not belong together: a transaction that
 * deletes and re-creates a key makes it vanish (the entry is read from the old state, the record from the new one), appear
 * twice, or answer another key's record. The same holds across the keys of an {@code IN} list read one after the other: a
 * slot freed by one key's record and taken by another's is served for both. The entries of every key are read and every
 * record loaded between two samples of the page manager's publication sequence that are equal and even, which no commit
 * can have interleaved with; otherwise the lookup starts again, and after {@link #MAX_ATTEMPTS} attempts runs once more with the
 * publications held off ({@link #readAgainstOneCommit}). Costs two volatile reads when no commit overlaps.
 * <p>
 * Under REPEATABLE_READ the lookup that overlapped a commit releases the pages IT pinned and reads again: the pages the transaction
 * pinned before the lookup are the snapshot of its earlier statements, and releasing them made a second read of one record answer the
 * newest value, and a read-modify-write that had read the old one commit over the newer (#14558). The only page of an earlier
 * statement a lookup releases is one that cannot hold a record an index entry names, because the record was created after the page was
 * pinned (#13159).
 * <p>
 * No commit has to overlap a lookup of a REPEATABLE_READ transaction for the entries and the records to be of two states: the index page
 * can be one the transaction pinned long before, and the bucket page one it reads now. An entry whose record holds another key, because
 * the slot was given to another record since, is then a stale index page (#15998): the pages of the index are released and the lookup is
 * read once more, and an entry that still names a record of another key is dropped.
 * <p>
 * A publication is waited out with {@link PageManager#awaitPublicationEnd} and kept off with
 * {@link PageManager#callWithPublicationsHeld}, never with the page-manager lock: the replicated apply of a replica publishes
 * without that lock (#10941), so a wait on it returned at once and a read under it could still pair the entries and the records
 * of two commits (#11755).
 * <p>
 * The records are held until all are loaded, so a lookup with more than {@link #MAX_ENTRIES} entries is not served here:
 * {@link #lookup} returns {@code null} and the caller streams the cursors as it did before.
 * <p>
 * The last resort cannot deadlock, because it takes its locks in the order a commit does: the database read lock first, the
 * publication hold (or the page-manager lock) after it. A publication held off waits for the hold with the database read lock, the
 * page-manager lock and its file locks taken. The read under the hold loads records by RID, which takes the database read lock
 * again, and that lock is fair: a reader that does not own it is refused as soon as a schema change queues for the write lock, which
 * waits for the commit that waits for the hold (#13112). Owning it before the hold makes that load a re-entry, which is always
 * granted. Beyond that the read under the hold takes no lock (it loads pages), and the reader holds no hold while it waits for one.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class ConsistentKeyLookup {
  /** More entries than this in one lookup are streamed by the caller instead of held. */
  public static final int MAX_ENTRIES  = 256;
  /** Attempts made before the lookup runs once more with the publications held off ({@link #readAgainstOneCommit}). */
  public static final int MAX_ATTEMPTS = 8;
  /**
   * How long an attempt waits for an open publication to end before it is spent, as the readers of {@code LocalBucket} wait
   * (#11505): a replica under write load has one open almost all the time, so an attempt that did not wait would be spent at once.
   */
  public static final long PUBLICATION_WAIT_NANOS      = TimeUnit.MILLISECONDS.toNanos(20);
  /** How long the last attempt waits for the publications in flight to end before it holds the next one off. */
  public static final long PUBLICATION_HOLD_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

  // for tests: called on the thread of a lookup once it has settled on the state it returns, to interleave a commit after it
  private static volatile Runnable afterLookupObserver;

  private ConsistentKeyLookup() {
  }

  /** For tests only: {@code observer} runs after every lookup settled on its state, before it returns; null removes it. */
  public static void setAfterLookupObserver(final Runnable observer) {
    afterLookupObserver = observer;
  }

  /**
   * @param database the database the index belongs to
   * @param index    the index to read
   * @param keys     the whole keys (one value per property of the index) to look up
   *
   * @return the entries of the keys, in the order of the keys, with their records loaded; an entry whose record is gone in
   * the state that was read is dropped as dangling. {@code null} when there are more than {@link #MAX_ENTRIES} entries
   */
  public static List<IndexCursorEntry> lookup(final DatabaseInternal database, final Index index, final List<Object[]> keys) {
    return lookup(database, index, keys, false, false);
  }

  private static List<IndexCursorEntry> lookup(final DatabaseInternal database, final Index index, final List<Object[]> keys,
      final boolean forQuery, final boolean prefix) {
    // The read events run code of the application, which may commit: not while the lookup compares commits or holds them off
    final DeferredReadEvents events = new DeferredReadEvents(database);
    final List<Object[]> allKeys = forQuery && index instanceof TypeIndex typeIndex ? withEqualNumbers(typeIndex, keys) : keys;
    final List<IndexCursorEntry> loaded;
    events.begin();
    try {
      loaded = lookupConsistently(database, index, allKeys, forQuery, prefix);
      if (loaded != null && allKeys != keys) {
        // a list indexed BY ITEM can hold both spellings of one number
        final Set<RID> found = new HashSet<>();
        loaded.removeIf(entry -> !found.add(entry.record.getIdentity()));
      }
    } finally {
      events.end();
    }
    final List<IndexCursorEntry> entries = loaded == null || events.isEmpty() ? loaded : fireReadEvents(events, loaded);
    final Runnable observer = afterLookupObserver;
    if (observer != null && entries != null)
      observer.run();
    return entries;
  }

  /**
   * The keys with, next to each, the ones its large numbers are looked up under too ({@link TypeIndex#equalNumberKeys}, issue #16311).
   * Done here rather than under the read of one key, so that every entry is checked against the key it was found under.
   */
  private static List<Object[]> withEqualNumbers(final TypeIndex index, final List<Object[]> keys) {
    List<Object[]> all = null;
    for (int i = 0; i < keys.size(); i++) {
      final List<Object[]> equalKeys = index.equalNumberKeys(keys.get(i));
      if (equalKeys != null && all == null)
        all = new ArrayList<>(keys.subList(0, i));
      if (all != null)
        if (equalKeys != null)
          all.addAll(equalKeys);
        else
          all.add(keys.get(i));
    }
    return all != null ? all : keys;
  }

  private static List<IndexCursorEntry> fireReadEvents(final DeferredReadEvents events, final List<IndexCursorEntry> loaded) {
    final List<IndexCursorEntry> entries = new ArrayList<>(loaded.size());
    for (final IndexCursorEntry entry : loaded) {
      final Record record = events.fire((Record) entry.record);
      if (record == entry.record)
        entries.add(entry);
      else if (record != null)
        entries.add(new IndexCursorEntry(entry.keys, record, entry.score));
    }
    return entries;
  }

  private static List<IndexCursorEntry> lookupConsistently(final DatabaseInternal database, final Index index,
      final List<Object[]> keys, final boolean forQuery, final boolean prefix) {
    final PageManager pageManager = database.getPageManager();
    final TransactionContext tx = database.getTransactionIfExists();
    boolean unpinnedForDangling = false;
    boolean unpinnedForReplaced = false;
    for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      // a commit or a replicated apply is publishing: wait for it to end instead of spending an attempt inside its window (#11755)
      final long before = pageManager.awaitPublicationEnd(PUBLICATION_WAIT_NANOS);
      if ((before & 1) != 0)
        // still publishing after the wait, or another one started: this attempt did no work, and a sequence odd on every attempt
        // ends in the read against one commit below
        continue;

      // What a commit that overlaps the attempt can tear is the pages the attempt pinned: the pages the transaction pinned before it
      // are the snapshot of its earlier statements, and a second read of one record must keep answering what the first did (#14558)
      final int mark = beginPinRecording(tx);
      try {
        final Read read = readAndLoad(database, index, keys, forQuery, prefix);
        if (read == null)
          return null;
        final boolean overlapped = pageManager.getPublicationSequence() != before;
        // an entry without a record, in a REPEATABLE_READ transaction, may be a page this transaction pinned before the
        // record was created: that page is released and the lookup read once more on the committed state
        final boolean stalePins = !overlapped && read.dangling != null && !unpinnedForDangling && isRepeatableRead(tx);
        // an entry whose record holds another key names a slot that was reused since this transaction pinned the page of the index
        final boolean staleIndex = !overlapped && read.replaced && !unpinnedForReplaced;
        if (!overlapped && !stalePins && !staleIndex)
          return read.entries;
        // the attempt is discarded either way: the pages it pinned are not the state the next one reads against, or a record read
        // before the stale page was refreshed would be served with one that was read after it
        if (tx != null)
          tx.releasePinsSince(mark);
        if (stalePins) {
          unpinnedForDangling = true;
          unpinStale(tx, index, read.dangling);
        }
        if (staleIndex) {
          unpinnedForReplaced = true;
          unpinIndex(tx, index);
        }
      } finally {
        endPinRecording(tx, mark);
      }
    }

    LogManager.instance().log(ConsistentKeyLookup.class, Level.FINE,
        "Lookup on index '%s' overlapped a commit %d times, reading it with the publications held off", null, index.getName(),
        MAX_ATTEMPTS);
    final boolean[] unpinned = { unpinnedForDangling, unpinnedForReplaced };
    final int mark = beginPinRecording(tx);
    try {
      final Read read = readAgainstOneCommit(database, () -> {
        // the read may run twice (under the hold, then under the lock): the pages of a run that was refused must not serve the next
        if (tx != null)
          tx.releasePinsSince(mark);
        Read held = readAndLoad(database, index, keys, forQuery, prefix);
        while (held != null && isRepeatableRead(tx)) {
          final boolean stalePins = held.dangling != null && !unpinned[0];
          final boolean staleIndex = held.replaced && !unpinned[1];
          if (!stalePins && !staleIndex)
            break;
          tx.releasePinsSince(mark);
          if (stalePins) {
            unpinned[0] = true;
            unpinStale(tx, index, held.dangling);
          }
          if (staleIndex) {
            unpinned[1] = true;
            unpinIndex(tx, index);
          }
          held = readAndLoad(database, index, keys, forQuery, prefix);
        }
        return held;
      }, "Lookup on index '" + index.getName() + "'");
      return read == null ? null : read.entries;
    } catch (final RuntimeException e) {
      // a read refused as torn (a replicated apply kept publishing) leaves no page it pinned behind for the transaction to go on with
      if (tx != null)
        tx.releasePinsSince(mark);
      throw e;
    } finally {
      endPinRecording(tx, mark);
    }
  }

  /**
   * What {@code index.get(key)} answers for each of the keys, read against one committed state: a cursor over their entries
   * with the records loaded, or {@code null} when there are too many entries to be held and the index's own streaming
   * cursors must be used.
   */
  public static IndexCursor lookupCursor(final Database database, final Index index, final List<Object[]> keys) {
    if (!(database instanceof DatabaseInternal internal))
      // a remote database has no page manager to sample: the caller reads the index as it did before
      return null;
    final List<IndexCursorEntry> entries = lookup(internal, index, keys);
    return entries == null ? null : new TempIndexCursor(entries);
  }

  /**
   * {@link #lookupCursor}, reading every key through {@link TypeIndex#getForQuery} (issue #14062): for a reader that answers a
   * client with what it finds, which must never take a lookup a concurrent CREATE, REBUILD or DROP INDEX left short for "the key
   * does not exist". Raises the {@link IndexException} of {@code getForQuery} instead, which every guarded reader treats as "read
   * again" ({@link TypeIndex#isStaleRead}). {@code null} as {@link #lookupCursor} answers it: too many entries to be held, or a
   * database with no page manager to sample, and the caller reads each key through {@link #getForQuery} then.
   */
  public static IndexCursor lookupCursorForQuery(final Database database, final TypeIndex index, final List<Object[]> keys) {
    if (!(database instanceof DatabaseInternal internal))
      return null;
    final List<IndexCursorEntry> entries = lookup(internal, index, keys, true, false);
    return entries == null ? null : new TempIndexCursor(entries);
  }

  /**
   * What {@code index.get(key)} answers, read against one committed state: the cursor of {@link #lookupCursor}, or the
   * index's own streaming cursor for a key too wide to be held.
   */
  public static IndexCursor get(final Database database, final Index index, final Object[] key) {
    final IndexCursor cursor = lookupCursor(database, index, List.<Object[]>of(key));
    return cursor != null ? cursor : index.get(key);
  }

  /**
   * {@link #get}, reading the index through {@link TypeIndex#getForQuery} (issue #9811): for a reader that answers a client
   * with what it finds, which must never take a lookup a concurrent CREATE, REBUILD or DROP INDEX left short for "the key does
   * not exist". Raises the {@link IndexException} of {@code getForQuery} instead, which every guarded reader treats as "read
   * again" ({@link TypeIndex#isStaleRead}).
   */
  public static IndexCursor getForQuery(final Database database, final TypeIndex index, final Object[] key) {
    if (database instanceof DatabaseInternal internal) {
      final List<IndexCursorEntry> entries = lookup(internal, index, List.<Object[]>of(key), true, false);
      if (entries != null)
        return new TempIndexCursor(entries);
    }
    return index.getForQuery(key);
  }

  /**
   * {@link #getForQuery} for the entries whose leading key columns equal {@code prefix}, a key shorter than the index's (issue
   * #11576), read through {@link TypeIndex#prefixForQuery}: against one committed state when there are at most
   * {@link #MAX_ENTRIES} of them, otherwise whole but without that guarantee, as {@link #getForQuery} answers a key too wide to be
   * held. A reader that must not miss an entry, a MERGE deciding whether to create, reads a prefix this way.
   */
  public static IndexCursor prefixForQuery(final Database database, final TypeIndex index, final Object[] prefix) {
    if (database instanceof DatabaseInternal internal) {
      final List<IndexCursorEntry> entries = lookup(internal, index, List.<Object[]>of(prefix), true, true);
      if (entries != null)
        return new TempIndexCursor(entries);
    }
    return index.prefixForQuery(prefix);
  }

  /**
   * Runs {@code read} until it ran between two samples of the publication sequence that are equal and even, so it saw one committed
   * state; after {@link #MAX_ATTEMPTS} attempts, once more through {@link #readAgainstOneCommit}, whose rules {@code read} follows.
   * The loop of {@link #lookup}, without its unpinning of the pages a REPEATABLE_READ transaction holds.
   *
   * @param indexName names the index in the message of the conflict
   */
  public static <T> T readConsistently(final DatabaseInternal database, final String indexName, final Supplier<T> read) {
    // What the read loads is for the index alone: no event fires for it, neither now nor later
    final DeferredReadEvents events = new DeferredReadEvents(database);
    events.begin();
    try {
      return readUntilConsistent(database, indexName, read);
    } finally {
      events.end();
    }
  }

  private static <T> T readUntilConsistent(final DatabaseInternal database, final String indexName, final Supplier<T> read) {
    final PageManager pageManager = database.getPageManager();
    for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      final long before = pageManager.awaitPublicationEnd(PUBLICATION_WAIT_NANOS);
      if ((before & 1) != 0)
        continue;
      final T result = read.get();
      if (pageManager.getPublicationSequence() == before)
        return result;
    }
    return readAgainstOneCommit(database, read, "Lookup on index '" + indexName + "'");
  }

  /**
   * The last attempt of a read that must see one committed state (#11755): runs {@code read} with no publication open and the next
   * one held off ({@link PageManager#callWithPublicationsHeld}), which excludes the local commits and the replicated apply of a
   * replica alike, and takes what it read only when the publication sequence stayed even and did not move under it.
   * <p>
   * When no moment without a publication came within {@link #PUBLICATION_HOLD_WAIT_NANOS} (one commit publishing for longer than
   * that, or a replica applying one entry for longer), the read runs under the page-manager lock, which waits for the local commit
   * and keeps every other local commit out: on a database no replicated entry is applied to that is every publisher, so the read
   * is served as it always was. It is taken only when the sequence stayed even and still under the lock; otherwise a replicated
   * apply overlapped it and the read is refused with a retryable {@link ConcurrentModificationException}, never answered from two
   * commits.
   * <p>
   * {@code read} must be short, must not publish and must not wait for anything a publication holds: it delays every commit and
   * apply of the JVM while it runs. It may run twice, so it must start from scratch every time. A {@code null} it returns is taken
   * as it is: it is the caller's "not held here", which promises no one state.
   * <p>
   * The whole call runs under the database read lock, taken before the hold and before the page-manager lock, which is the order of a
   * commit (it holds the read lock while it waits for the holds to be released). {@code read} loads records, which takes that lock:
   * taken after the hold it is a new acquisition, and the fair lock refuses one while a writer is queued, a schema change that
   * waits for the very commit that waits for this hold (#13112). Taken first, the load re-enters a lock this thread owns.
   *
   * @param what names the read in the message of the conflict
   */
  public static <T> T readAgainstOneCommit(final DatabaseInternal database, final Supplier<T> read, final String what) {
    return database.executeInReadLock(() -> readAgainstOneCommitUnderReadLock(database.getPageManager(), read, what));
  }

  @SuppressWarnings("unchecked")
  private static <T> T readAgainstOneCommitUnderReadLock(final PageManager pageManager, final Supplier<T> read, final String what) {
    final Object[] result = { NOT_READ };
    final Boolean held;
    try {
      held = pageManager.callWithPublicationsHeld(PUBLICATION_HOLD_WAIT_NANOS, () -> readIfOneCommit(pageManager, read, result));
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new DatabaseOperationException("Error reading against one committed state: " + what, e);
    }
    // a null read is the caller's "not held here", which claims no one state: taken whenever the read ran
    if (Boolean.TRUE.equals(held) || (held != null && result[0] == null))
      return (T) result[0];

    final Boolean locked = (Boolean) pageManager.executeInLock(() -> readIfOneCommit(pageManager, read, result));
    if (locked || result[0] == null)
      return (T) result[0];
    throw new ConcurrentModificationException(what + " could not be read against one committed state: a replicated apply kept "
        + "publishing through the whole wait. Please retry the operation");
  }

  /** What {@link #readIfOneCommit} leaves when a publication was open and it did not run the read. */
  private static final Object NOT_READ = new Object();

  /**
   * Runs {@code read} into {@code result}[0], and tells whether no publication was open or started meanwhile; leaves
   * {@link #NOT_READ} there without running it when one was open.
   */
  private static <T> Boolean readIfOneCommit(final PageManager pageManager, final Supplier<T> read, final Object[] result) {
    result[0] = NOT_READ;
    final long sequence = pageManager.getPublicationSequence();
    if ((sequence & 1) != 0)
      return Boolean.FALSE;
    result[0] = read.get();
    return pageManager.getPublicationSequence() == sequence;
  }

  /**
   * @param dangling the RIDs of the entries whose record could not be loaded, or null when every record was
   * @param replaced whether an entry was left out because its record holds another key. Only in a REPEATABLE_READ transaction
   */
  private record Read(List<IndexCursorEntry> entries, List<RID> dangling, boolean replaced) {
  }

  private static Read readAndLoad(final DatabaseInternal database, final Index index, final List<Object[]> keys,
      final boolean forQuery, final boolean prefix) {
    // what this read finds pinned already may be older than what it reads now
    final TransactionContext tx = database.getTransactionIfExists();
    final boolean olderPins = isRepeatableRead(tx) && tx.holdsPages();
    final List<Object[]> entryKeys = new ArrayList<>(keys.size());
    final List<RID> rids = new ArrayList<>(keys.size());
    for (final Object[] key : keys) {
      final IndexCursor cursor;
      if (prefix)
        cursor = ((TypeIndex) index).onePrefixForQuery(key);
      else
        cursor = forQuery && index instanceof TypeIndex typeIndex ? typeIndex.getOneKeyForQuery(key) : index.get(key);
      try {
        while (cursor.hasNext()) {
          if (rids.size() >= MAX_ENTRIES)
            return null;
          rids.add(cursor.next().getIdentity());
          entryKeys.add(key);
        }
      } finally {
        cursor.close();
      }
    }

    final List<IndexCursorEntry> entries = new ArrayList<>(rids.size());
    List<RID> dangling = null;
    boolean replaced = false;
    for (int i = 0; i < rids.size(); i++) {
      final RID rid = rids.get(i);
      try {
        final Record record = database.lookupByRID(rid, true);
        if (olderPins && record instanceof final Document document
            && !IndexKeyCheck.mayBeIndexedUnder(database, index, document, entryKeys.get(i)))
          replaced = true;
        else
          entries.add(new IndexCursorEntry(entryKeys.get(i), record, 1));
      } catch (final RecordNotFoundException e) {
        // in a state no commit overlapped, an entry without a record is dangling and dropped, as the scan of an index does
        if (dangling == null)
          dangling = new ArrayList<>(2);
        dangling.add(rid);
      }
    }
    return new Read(entries, dangling, replaced);
  }

  /**
   * Whether the transaction reads at REPEATABLE_READ: the level it began with, not the database's default (#13159), since
   * {@code begin(REPEATABLE_READ)} on a READ_COMMITTED default database pins pages all the same.
   */
  private static boolean isRepeatableRead(final TransactionContext tx) {
    return tx != null && tx.isRepeatableRead();
  }

  private static int beginPinRecording(final TransactionContext tx) {
    return tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
  }

  private static void endPinRecording(final TransactionContext tx, final int mark) {
    if (tx != null)
      tx.endPinRecording(mark);
  }

  /**
   * Under REPEATABLE_READ an entry whose record is not there may be a page this transaction pinned before the record was created
   * (#13159), or an index page pinned before the record was deleted and created again (#9397). The page that lacked each record is
   * released, and so are the pages of the index, so the lookup is repeated on the committed state. The pages of the bucket the
   * records of the other entries are on, and every other page the transaction pinned, stay: what an earlier statement read there is
   * the snapshot a later read must repeat (#14558).
   */
  private static void unpinStale(final TransactionContext tx, final Index index, final List<RID> dangling) {
    if (tx == null)
      return;
    for (final RID rid : dangling)
      tx.unpinPageOf(rid.getBucketId(), rid.getPosition());
    unpinIndex(tx, index);
  }

  /**
   * Releases the pages of the index alone, for an entry whose record holds another key (#15998): the entry is the stale side, and the
   * page of the record may be the snapshot of an earlier statement (#14558).
   */
  private static void unpinIndex(final TransactionContext tx, final Index index) {
    if (index instanceof IndexInternal internal)
      tx.unpinIndexFiles(internal.getFileIds());
  }
}
