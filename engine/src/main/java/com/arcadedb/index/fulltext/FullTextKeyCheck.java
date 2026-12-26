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
package com.arcadedb.index.fulltext;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentIndexer;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

/**
 * Tells whether a record, as it reads now, is still an answer of the lookup of a full-text index that named it (issue #16049). The
 * values of the record go through the postings the index writes for them, and the key through the postings {@link LSMTreeFullTextIndex#get}
 * looks up, so analyzers, qualifiers and collections count as they do in the index. It reads the record alone, never the index.
 * <p>
 * A record that cannot be checked is kept: a row must not be lost for that.
 */
public final class FullTextKeyCheck {
  private final DatabaseInternal           database;
  private final Object[]                   key;
  private final Map<Integer, BucketLookup> lookups = new HashMap<>();
  private       boolean                    failureLogged;

  private record BucketLookup(LSMTreeFullTextIndex index, List<Set<Object>> wanted) {
  }

  /** @param key the key the index was looked up with, which every entry of the answer carries */
  public FullTextKeyCheck(final DatabaseInternal database, final Index index, final Object[] key) {
    this.database = database;
    this.key = key;
    if (index instanceof final TypeIndex typeIndex)
      for (final Index onBucket : typeIndex.getIndexesOnBuckets())
        add(onBucket);
    else
      add(index);
  }

  private void add(final Index index) {
    if (index instanceof final LSMTreeFullTextIndex fullText)
      lookups.put(fullText.getAssociatedBucketId(), new BucketLookup(fullText, fullText.lookupPostings(key)));
  }

  public boolean isLookupOf(final Object[] key) {
    return this.key == key || Arrays.equals(this.key, key);
  }

  public boolean matches(final Document record) {
    final BucketLookup lookup = record.getIdentity() != null ? lookups.get(record.getIdentity().getBucketId()) : null;
    if (lookup == null)
      return true;
    try {
      final DocumentIndexer indexer = database.getIndexer();
      if (matches(indexer, lookup, record))
        return true;
      // a record the transaction changed, or one a listener rewrote on read, is indexed under other values than the ones it answers
      final Document indexed = indexer.getIndexedStateIfDifferent(record);
      return indexed != null && matches(indexer, lookup, indexed);
    } catch (final IndexException | IllegalArgumentException | UnsupportedOperationException | ClassCastException e) {
      logFailure(lookup, record, e);
      return true;
    }
  }

  /** Once per check: what fails on one record can fail on every record of the search. */
  private void logFailure(final BucketLookup lookup, final Document record, final RuntimeException e) {
    if (failureLogged)
      return;
    failureLogged = true;
    LogManager.instance().log(this, Level.FINE,
        "Record %s cannot be checked against full-text index '%s' and is kept in the answer, as is any other the check fails on", e,
        record.getIdentity(), lookup.index().getName());
  }

  private static boolean matches(final DocumentIndexer indexer, final BucketLookup lookup, final Document record) {
    final List<Set<Object>> wanted = lookup.wanted();
    final boolean[] found = new boolean[wanted.size()];
    indexer.forEachIndexKey(lookup.index(), record, values -> lookup.index().forEachBulkEntry(values, record.getIdentity(), (posting, rid) -> {
      final Object stored = lookup.index().storedPosting(posting[0]);
      for (int i = 0; i < found.length; i++)
        if (!found[i] && wanted.get(i).contains(stored))
          found[i] = true;
    }));
    for (final boolean one : found)
      if (!one)
        return false;
    return true;
  }
}
