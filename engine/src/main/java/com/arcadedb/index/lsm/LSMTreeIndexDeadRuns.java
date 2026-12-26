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
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.MutablePage;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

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
  private static final int MAX_RUNS      = 4_096;

  private record Bound(boolean ascending, boolean inclusive, List<Object> keys) {
    private Bound(final boolean ascending, final boolean inclusive, final Object[] keys) {
      this(ascending, inclusive, keys == null ? List.of() : Arrays.asList(keys.clone()));
    }
  }

  /**
   * @param reached the key the scan got to: no key from the bound up to it, itself not included, is live
   * @param entries how many entries each page has between the two, by page number
   */
  private record Run(Object[] reached, int[] entries) {
  }

  private final LSMTreeIndexMutable index;
  private final Map<Bound, Run>     runs = new ConcurrentHashMap<>();
  // for tests only, and exact only when the scans ran on one thread
  private       long                keysPassed;

  LSMTreeIndexDeadRuns(final LSMTreeIndexMutable index) {
    this.index = index;
  }

  /** The key a scan of {@code pages} can start at in place of {@code from}, itself included, or null when it has to start at the bound. */
  Object[] find(final BasePage[] pages, final boolean ascending, final Object[] from, final boolean inclusive) {
    if (runs.isEmpty())
      return null;
    final Run run = runs.get(new Bound(ascending, inclusive, from));
    if (run == null || pages.length < run.entries.length)
      return null;
    final int[] entries = countEntries(pages, ascending, from, run.reached);
    if (entries == null)
      return null;
    for (int i = 0; i < entries.length; i++)
      if (entries[i] != (i < run.entries.length ? run.entries[i] : 0))
        return null;
    return run.reached;
  }

  /** Every key from the bound up to {@code reached} is dead in {@code pages}, the compacted series included. */
  void remember(final BasePage[] pages, final boolean ascending, final Object[] from, final boolean inclusive, final Object[] reached) {
    final int[] entries = countEntries(pages, ascending, from, reached);
    if (entries == null)
      return;
    if (runs.size() >= MAX_RUNS)
      runs.clear();
    runs.put(new Bound(ascending, inclusive, from), new Run(reached, entries));
  }

  void addKeysPassed(final int deadKeys) {
    keysPassed += deadKeys;
  }

  /** How many deleted keys the scans of this file passed before they found their first live one. */
  long getKeysPassedForTesting() {
    return keysPassed;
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
