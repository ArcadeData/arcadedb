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
import com.arcadedb.database.RID;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.MutablePage;

import java.time.temporal.Temporal;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.Iterator;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Where the range scans of one mutable index file found their first live key, so that the next scan from the same bound does not
 * pass the deleted keys before it again. A table that works as a queue (take the first row, delete it) leaves one deleted key behind
 * with every row it gives, and all of them stay in front of the first live one until a full compaction.
 * <p>
 * A run is only used while it can be proven from the pages the scan reads. A page of this file only ever gains entries, a deletion
 * included, and none is changed or removed: when each page still has as many entries between the bound and the key that was reached,
 * they are the same entries, all of them dead. A smaller key that was added since, by any thread and on any node, makes the count
 * differ, and the scan starts at its bound. The compacted series below the file do not change while it is the current one: what a
 * compaction adds to them are the entries of these pages, and it ends with a new file, whose runs are found anew.
 */
final class LSMTreeIndexDeadRuns {
  /** Fewer deleted keys than this are passed again: finding out that a run still holds costs two searches in each page. */
  static final         int MIN_DEAD_KEYS = 16;
  static final         int MAX_RUNS      = 4_096;

  private final LSMTreeIndexMutable index;
  private final Map<Start, Run>     runs = new ConcurrentHashMap<>();
  // for tests only
  private final LongAdder           keysPassed = new LongAdder();

  /**
   * Where a scan starts. Every range scan makes one, so it takes over the keys it is given and copies only a value that can be changed
   * in place.
   */
  static final class Start {
    private final boolean  ascending;
    private final boolean  inclusive;
    /** Null for a scan without a bound. */
    private final Object[] from;

    private Start(final boolean ascending, final boolean inclusive, final Object[] from) {
      this.ascending = ascending;
      this.inclusive = inclusive;
      this.from = from;
    }

    /**
     * Null when the keys cannot be kept, see {@link #ownKeys}: such a scan neither uses a run nor leaves one.
     *
     * @param keys the converted bound: the array is the cursor's own, its values can still be the caller's
     */
    static Start of(final boolean ascending, final boolean inclusive, final Object[] keys) {
      if (keys == null)
        return new Start(ascending, inclusive, null);
      final Object[] own = ownKeys(keys);
      return own == null ? null : new Start(ascending, inclusive, own);
    }

    @Override
    public boolean equals(final Object o) {
      // deepEquals: a binary key is compared by its bytes
      return o instanceof Start other && ascending == other.ascending && inclusive == other.inclusive && Arrays.deepEquals(from, other.from);
    }

    @Override
    public int hashCode() {
      return (Arrays.deepHashCode(from) * 31 + Boolean.hashCode(ascending)) * 31 + Boolean.hashCode(inclusive);
    }
  }

  /**
   * The keys with their own copy of every value that can be changed in place, the same array when there is none. Null for a value of
   * another kind, a list for one, which is then not remembered.
   */
  private static Object[] ownKeys(final Object[] keys) {
    Object[] own = keys;
    for (int i = 0; i < keys.length; i++) {
      final Object key = keys[i];
      final Object copy;
      if (key == null || key instanceof String || key instanceof Number || key instanceof Boolean || key instanceof Temporal
          || key instanceof RID || key instanceof UUID)
        continue;
      else if (key instanceof byte[] bytes)
        copy = bytes.clone();
      else if (key instanceof Date date)
        copy = date.clone();
      else if (key instanceof Calendar calendar)
        copy = calendar.clone();
      else
        return null;
      if (own == keys)
        own = keys.clone();
      own[i] = copy;
    }
    return own;
  }

  /** A copy of the keys that shares neither the array nor a value that can be changed with a cursor or its caller, see {@link #ownKeys}. */
  private static Object[] copyOf(final Object[] keys) {
    final Object[] own = ownKeys(keys);
    return own == keys ? keys.clone() : own;
  }

  /**
   * @param reached the key the scan got to: no key from the bound up to it, itself not included, is live
   * @param entries how many entries each page has between the two, by page number
   */
  private record Run(Object[] reached, int[] entries) {
  }

  LSMTreeIndexDeadRuns(final LSMTreeIndexMutable index) {
    this.index = index;
  }

  /**
   * The key a scan of {@code pages} can start at, itself included, or null when it has to start at its bound. It is the array that is
   * kept here: only to be read, and never to be handed to the caller of the cursor.
   */
  Object[] find(final BasePage[] pages, final Start start) {
    if (runs.isEmpty())
      return null;
    final Run run = runs.get(start);
    if (run == null || pages.length < run.entries.length)
      return null;
    final int[] entries = countEntries(pages, start.ascending, start.from, run.reached);
    if (entries == null)
      return null;
    for (int i = 0; i < entries.length; i++)
      if (entries[i] != (i < run.entries.length ? run.entries[i] : 0))
        return null;
    return run.reached;
  }

  /** Every key from the bound up to {@code reached} is dead in {@code pages}, the compacted series included. */
  void remember(final BasePage[] pages, final Start start, final Object[] reached) {
    final Object[] kept = copyOf(reached);
    if (kept == null)
      return;
    final int[] entries = countEntries(pages, start.ascending, start.from, reached);
    if (entries == null)
      return;
    if (runs.size() >= MAX_RUNS && !runs.containsKey(start))
      dropHalf();
    runs.put(start, new Run(kept, entries));
  }

  /**
   * Every second run, whichever they are: with more bounds than there is room for, each scan would find nothing if all were dropped. A
   * dropped one costs the next scan from its bound the deleted keys it passes again.
   */
  private void dropHalf() {
    boolean drop = true;
    for (final Iterator<Start> it = runs.keySet().iterator(); it.hasNext(); drop = !drop) {
      it.next();
      if (drop)
        it.remove();
    }
  }

  int getRunsForTesting() {
    return runs.size();
  }

  void addKeysPassed(final int deadKeys) {
    keysPassed.add(deadKeys);
  }

  /** How many deleted keys the scans of this file passed before they found their first live one. */
  long getKeysPassedForTesting() {
    return keysPassed.sum();
  }

  /** Null when a page has changes that are not committed: a rollback would take entries away, and others could take their place. */
  private int[] countEntries(final BasePage[] pages, final boolean ascending, final Object[] from, final Object[] reached) {
    final Object[] fromProbe = LSMTreeIndexAbstract.encodeKeysForPageProbe(from);
    final Object[] reachedProbe = LSMTreeIndexAbstract.encodeKeysForPageProbe(reached);
    final int[] entries = new int[pages.length];
    for (int i = 0; i < pages.length; i++) {
      if (pages[i] instanceof MutablePage)
        return null;
      final int count = index.getCount(pages[i]);
      if (count == 0)
        continue;
      final Binary buffer = new Binary(pages[i].slice());
      final int first = fromProbe == null ? 0 : entriesBefore(i, count, buffer, fromProbe, ascending);
      entries[i] = entriesBefore(i, count, buffer, reachedProbe, ascending) - first;
    }
    return entries;
  }

  /** How many entries of the page a scan in this direction, over the whole page, passes before it comes to {@code keys}. */
  private int entriesBefore(final int pageNumber, final int count, final Binary buffer, final Object[] keys, final boolean ascending) {
    final LSMTreeIndexAbstract.LookupResult result = index.lookupInPage(pageNumber, count, buffer, keys, ascending ? 2 : 3);
    if (ascending)
      return result.keyIndex;
    return result.outside ? count : count - 1 - result.keyIndex;
  }
}
