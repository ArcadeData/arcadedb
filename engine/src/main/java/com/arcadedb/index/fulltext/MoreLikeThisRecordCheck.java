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
import com.arcadedb.database.RID;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * Tells how many of the terms a More Like This search selected a record holds, as the record reads now (issue #16121): what
 * {@link FullTextRecordCheck} tells for a query. The terms are the ones the search selected, told by
 * {@link FullTextSearch#searchMoreLikeThis}: they are not selected again, because the statistics they were selected from have moved.
 * The number of them a record holds is the score the search gives it, and a record that holds none is not a match. The values of the
 * record go through the postings the index writes for them, so analyzers, collations and collections count as they do in the index,
 * and the index is not read.
 * <p>
 * Each index searched adds its own terms: the members of a logical index select them each from their own statistics, and a record is
 * held to the terms of the index of its own bucket.
 * <p>
 * Not thread-safe.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class MoreLikeThisRecordCheck {
  /** {@link #countTerms}: the record cannot be checked. It is to be answered as the search did: a row must not be lost for that. */
  public static final int UNKNOWN = -1;

  // Test-only: how many records were checked. Nothing in production reads it; a JVM-wide counter is safe to assert on because this
  // module's tests run sequentially in one fork.
  private static final AtomicLong checks = new AtomicLong();

  private final DatabaseInternal          database;
  private final Map<Integer, BucketTerms> byBucket = new HashMap<>();
  private       boolean                   failureLogged;

  /**
   * @param terms the stored key of every term selected, with the number of terms stored under it: a property with
   *              {@code COLLATE CI} stores the terms that differ by case under one key, and the search counts each of them
   */
  private record BucketTerms(LSMTreeFullTextIndex index, Map<Object, Integer> terms) {
  }

  public MoreLikeThisRecordCheck(final DatabaseInternal database) {
    this.database = database;
  }

  public static long getChecksForTesting() {
    return checks.get();
  }

  /** The search of the buckets of one index selected {@code terms}. The buckets share the properties and the analyzers. */
  void add(final List<LSMTreeFullTextIndex> bucketIndexes, final List<String> terms) {
    final LSMTreeFullTextIndex first = bucketIndexes.getFirst();
    final List<String> propertyNames = first.getPropertyNames();
    final Map<Object, Integer> storedTerms = HashMap.newHashMap(terms.size());
    for (final String term : terms)
      storedTerms.merge(first.storedPosting(FullTextKeys.unqualifiedKey(propertyNames, term)), 1, Integer::sum);
    for (final LSMTreeFullTextIndex bucketIndex : bucketIndexes)
      byBucket.put(bucketIndex.getAssociatedBucketId(), new BucketTerms(bucketIndex, storedTerms));
  }

  /** How many of the selected terms {@code record} holds, 0 when it is not a match, or {@link #UNKNOWN}. */
  public int countTerms(final Document record) {
    final RID rid = record.getIdentity();
    final BucketTerms bucket = rid != null ? byBucket.get(rid.getBucketId()) : null;
    if (bucket == null)
      return UNKNOWN;
    checks.incrementAndGet();
    try {
      final DocumentIndexer indexer = database.getIndexer();
      final int count = countTerms(indexer, bucket, record);
      if (count > 0)
        return count;
      // a record the transaction changed, or one a listener rewrote on read, is indexed under other values than the ones it answers
      final Document indexed = indexer.getIndexedStateIfDifferent(record);
      return indexed != null ? countTerms(indexer, bucket, indexed) : 0;
    } catch (final IndexException | IllegalArgumentException | UnsupportedOperationException | ClassCastException e) {
      logFailure(bucket, record, e);
      return UNKNOWN;
    }
  }

  private static int countTerms(final DocumentIndexer indexer, final BucketTerms bucket, final Document record) {
    final LSMTreeFullTextIndex index = bucket.index();
    final Set<Object> found = new HashSet<>();
    indexer.forEachIndexKey(index, record, values -> index.forEachBulkEntry(values, record.getIdentity(), (posting, rid) -> {
      // the posting of a null value, which no term reaches
      if (posting[0] == null)
        return;
      final Object stored = index.storedPosting(posting[0]);
      if (bucket.terms().containsKey(stored))
        found.add(stored);
    }));
    int count = 0;
    for (final Object stored : found)
      count += bucket.terms().get(stored);
    return count;
  }

  /** Once per check: what fails on one record can fail on every record of the search. */
  private void logFailure(final BucketTerms bucket, final Document record, final RuntimeException e) {
    if (failureLogged)
      return;
    failureLogged = true;
    LogManager.instance().log(this, Level.FINE,
        "Record %s cannot be checked against the terms searched in full-text index '%s' and is kept in the answer, as is any other the check fails on",
        e, record.getIdentity(), bucket.index().getName());
  }
}
