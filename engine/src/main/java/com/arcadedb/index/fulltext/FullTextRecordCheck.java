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
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import org.apache.lucene.search.FuzzyQuery;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * Tells whether a record, as it reads now, is still a match of the search of a full-text index that named it (issue #16074): what
 * {@link FullTextKeyCheck} tells for the lookup of some words, for a query in the Lucene syntax. The values of the record go through
 * the postings the index writes for them, so analyzers, qualifiers and collections count as they do in the index, and the query is
 * decided on those postings clause by clause, as {@link FullTextQueryExecutor} decides it on the index: terms, required and
 * excluded clauses, groups, phrases, prefixes, wildcards, fuzzy terms and regexps, on a BM25 and on a CLASSIC index alike. It reads
 * the record alone; the index is read once, and only for a fuzzy clause, to know the terms the clause expands to.
 * <p>
 * A record that cannot be checked is kept: a row must not be lost for that. So is a record its postings do not decide: one without
 * a posting under a group made only of excluded clauses, and one of a bucket the search does not read.
 * <p>
 * Not thread-safe: one per search, used by the thread that reads its rows.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class FullTextRecordCheck {
  // Test-only: how many records were checked. Nothing in production reads it; a JVM-wide counter is safe to assert on because this
  // module's tests run sequentially in one fork.
  private static final AtomicLong checks = new AtomicLong();

  private final DatabaseInternal                                database;
  private final String                                          queryText;
  private final List<String>                                    restrictedFields;
  private final WorkGuard                                       guard;
  private final List<LSMTreeFullTextIndex>                      bucketIndexes = new ArrayList<>();
  private final Map<Integer, BucketCheck>                       byBucket      = new HashMap<>();
  private final FullTextQueryExecutor.RecordImage               image         = new FullTextQueryExecutor.RecordImage();
  private       Map<FuzzyQuery, FullTextQueryExecutor.FuzzyChoice> fuzzyChoices;
  private       boolean                                         failureLogged;

  private record BucketCheck(LSMTreeFullTextIndex index, FullTextQueryExecutor.RecordCheck check) {
  }

  /**
   * @param indexes          the indexes searched: one, or the per-type indexes of a logical index
   * @param restrictedFields the properties the unqualified clauses of the query are searched in, or null for every property
   */
  public FullTextRecordCheck(final DatabaseInternal database, final List<TypeIndex> indexes, final String queryText,
      final List<String> restrictedFields, final WorkGuard guard) {
    this.database = database;
    this.queryText = queryText;
    this.restrictedFields = restrictedFields;
    this.guard = guard;
    for (final TypeIndex typeIndex : indexes) {
      final List<LSMTreeFullTextIndex> buckets = FullTextSearch.getBucketIndexes(typeIndex);
      if (buckets.isEmpty())
        continue;
      // the query is parsed with the analyzers and the properties of the index, which the buckets of a type share
      final FullTextQueryExecutor.RecordCheck check = new FullTextQueryExecutor(buckets.getFirst(), guard, restrictedFields,
          null).recordCheck(queryText, this::fuzzyChoices);
      for (final LSMTreeFullTextIndex bucket : buckets)
        byBucket.put(bucket.getAssociatedBucketId(), new BucketCheck(bucket, check));
      bucketIndexes.addAll(buckets);
    }
  }

  public static long getChecksForTesting() {
    return checks.get();
  }

  /** Whether {@code record} is a match of the search, or cannot be told not to be. */
  public boolean matches(final Document record) {
    final RID rid = record.getIdentity();
    final BucketCheck check = rid != null ? byBucket.get(rid.getBucketId()) : null;
    if (check == null)
      return true;
    checks.incrementAndGet();
    try {
      final DocumentIndexer indexer = database.getIndexer();
      if (decide(indexer, check, record) != FullTextQueryExecutor.NO)
        return true;
      // a record the transaction changed, or one a listener rewrote on read, is indexed under other values than the ones it answers
      final Document indexed = indexer.getIndexedStateIfDifferent(record);
      return indexed != null && decide(indexer, check, indexed) != FullTextQueryExecutor.NO;
    } catch (final IndexException | IllegalArgumentException | UnsupportedOperationException | ClassCastException e) {
      logFailure(check, record, e);
      return true;
    }
  }

  private byte decide(final DocumentIndexer indexer, final BucketCheck check, final Document record) {
    final LSMTreeFullTextIndex index = check.index();
    image.clear();
    indexer.forEachIndexKey(index, record, values -> {
      image.values.add(values.clone());
      index.forEachBulkEntry(values, record.getIdentity(), (posting, rid) -> {
        // the posting of a null value, which no query reaches
        if (posting[0] != null)
          image.keys.add(String.valueOf(index.storedPosting(posting[0])));
      });
    });
    return check.check().decide(image);
  }

  /** Read once, when the first record holds a term a fuzzy clause may match: most searches have no such clause. */
  private Map<FuzzyQuery, FullTextQueryExecutor.FuzzyChoice> fuzzyChoices() {
    if (fuzzyChoices == null)
      fuzzyChoices = FullTextQueryExecutor.chooseFuzzyTerms(bucketIndexes, queryText, guard, restrictedFields);
    return fuzzyChoices;
  }

  /** Once per check: what fails on one record can fail on every record of the search. */
  private void logFailure(final BucketCheck check, final Document record, final RuntimeException e) {
    if (failureLogged)
      return;
    failureLogged = true;
    LogManager.instance().log(this, Level.FINE,
        "Record %s cannot be checked against the search of full-text index '%s' and is kept in the answer, as is any other the check fails on",
        e, record.getIdentity(), check.index().getName());
  }
}
