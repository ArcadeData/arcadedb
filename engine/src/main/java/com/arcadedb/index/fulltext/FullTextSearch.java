/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.FullTextPostingRID;
import com.arcadedb.query.sql.executor.RIDFilter;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.schema.MultiTypeIndexes;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared entry point for full-text search (BM25 or CLASSIC similarity) over a type's full-text index. Used by the
 * SEARCH_INDEX SQL function and by callers that need scored results without going through SQL.
 */
public class FullTextSearch {
  private static final int      MAX_EXPLAIN_TERMS = 64;
  // The map-returning search paths expose scores by RID and never read the cursor entry keys, so one shared empty array
  // stands in for them rather than allocating a throwaway per bucket.
  private static final Object[] NO_KEYS           = new Object[0];

  // Test-only: counts how many times scanDocumentFrequencies() has run. Nothing in production reads it; it exists so a
  // regression test can assert a multi-property conjunction scans document frequencies once for the whole query rather
  // than once per constrained property (issue #6436). A single JVM-wide counter is only safe to assert on because this
  // module's tests run sequentially in one fork (forkCount=1, no parallel JUnit config); a concurrent test run would
  // need this reworked into something scoped per-test.
  private static final AtomicLong documentFrequencyScanInvocations = new AtomicLong();

  static long getDocumentFrequencyScanInvocationsForTesting() {
    return documentFrequencyScanInvocations.get();
  }

  static void resetDocumentFrequencyScanInvocationsForTesting() {
    documentFrequencyScanInvocations.set(0L);
  }

  private FullTextSearch() {
  }

  /**
   * Resolves a full-text index by name and validates it is a full-text type index. The TypeIndex found while validating
   * is returned directly, so a caller that already needs to search or inspect it (e.g. {@link #search(TypeIndex, String, int)})
   * does not repeat the schema lookup by name. What is saved is that one lookup, not the bucket array itself: this
   * method's own validation and {@code search}'s iteration each call {@link TypeIndex#getIndexesOnBuckets()}
   * independently, so the array is still materialized once per call.
   *
   * @throws com.arcadedb.exception.SchemaException if no index carries that name
   * @throws InvalidArgumentException               if the index exists but is not a full-text type index: the caller named the wrong
   *                                                index (issue #12809). A Cypher TEXT index is not one (see
   *                                                {@link #requireNotTextIndex})
   */
  public static TypeIndex resolveFullTextIndex(final Database database, final String indexName) {
    final Index index = database.getSchema().getIndexByName(indexName);

    if (!(index instanceof final TypeIndex typeIndex))
      throw new InvalidArgumentException("Index '" + indexName + "' is not a type index");

    final IndexInternal[] bucketIndexes = typeIndex.getIndexesOnBuckets();
    if (bucketIndexes.length == 0 || !(bucketIndexes[0] instanceof LSMTreeFullTextIndex))
      throw new InvalidArgumentException("Index '" + indexName + "' is not a full-text index");

    requireNotTextIndex(typeIndex, indexName);
    return typeIndex;
  }

  /**
   * Refuses a Cypher TEXT index, which is a FULL_TEXT index over case-sensitive trigrams ({@link TextTrigramAnalyzer#isTextIndex}) and
   * no full-text index for a search: a BM25 search of its trigrams answers every row that shares any three characters with the query,
   * and no row for a query of one or two characters (issues #13934 and #15231). It is the one refusal of every surface that resolves a
   * full-text index by name, so the SQL functions, the full-text and hybrid search services and the openCypher procedures answer the
   * same name alike.
   *
   * @throws InvalidArgumentException if {@code typeIndex} is a TEXT index
   */
  public static void requireNotTextIndex(final TypeIndex typeIndex, final String indexName) {
    if (TextTrigramAnalyzer.isTextIndex(typeIndex))
      throw new InvalidArgumentException("Index '" + indexName
          + "' is a TEXT index, not a full-text index: in openCypher query it with CONTAINS, STARTS WITH or ENDS WITH");
  }

  /**
   * Resolves the full-text indexes a name designates, at least one: the one {@code Type[property]} index, or the per-type indexes
   * a {@code CREATE FULLTEXT INDEX ... FOR (n:A|B)} spans, which SQL and openCypher resolve alike (issues #10914 and #11014).
   *
   * @throws com.arcadedb.exception.SchemaException if no index carries that name
   * @throws InvalidArgumentException               if the index exists but is not a full-text type index
   * @throws CommandExecutionException              if the name is a logical index none of whose per-type indexes is left
   */
  public static List<TypeIndex> resolveFullTextIndexes(final Database database, final String indexName) {
    // An index name is unique across the database, so a name that is an index is not a logical one: the lookup of the logical
    // records walks the types, and is paid only by a name that is not an index
    final Schema schema = database.getSchema();
    final List<TypeIndex> logical = schema.existsIndex(indexName) ? null : MultiTypeIndexes.resolve(schema, indexName);
    if (logical == null)
      return List.of(resolveFullTextIndex(database, indexName));
    if (logical.isEmpty())
      throw new CommandExecutionException("Index '" + indexName + "' has no full-text index left");
    for (final TypeIndex typeIndex : logical)
      resolveFullTextIndex(database, typeIndex.getName());
    return logical;
  }

  /**
   * Searches every index of a logical index over several types (issue #11137) and merges the matches. A record belongs to one type, so
   * no two indexes match the same RID and the merge never overwrites; each index brings up to {@code limit} matches, whose union
   * contains the global best {@code limit}, and the caller ranks and trims it. BM25 statistics are those of each index, so a score is
   * relative to the index of its own type.
   */
  public static Map<RID, Float> search(final List<TypeIndex> typeIndexes, final String queryText, final int limit) {
    return search(typeIndexes, queryText, limit, WorkGuard.forCommandDeadline(null), null, null, null);
  }

  /**
   * {@link #search(List, String, int)} with the guard, the restriction to some properties, the RID filter and the postings reuse of
   * {@link #search(TypeIndex, String, int, WorkGuard, List, RIDFilter, FullTextPostingsReuse)}, each applied to every index.
   * <p>
   * A fuzzy term expands to the best {@code fuzzyMaxExpansions} terms of all the indexes together, as it does over the buckets of one
   * type, and as one Lucene index over those types would (issue #12478): the terms are chosen once over the buckets of every index,
   * then each index matches the ones it holds.
   */
  public static Map<RID, Float> search(final List<TypeIndex> typeIndexes, final String queryText, final int limit,
      final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter, final FullTextPostingsReuse reuse) {
    if (typeIndexes.size() == 1)
      return search(typeIndexes.getFirst(), queryText, limit, guard, restrictedFields, ridFilter, reuse);

    final DatabaseInternal database = typeIndexes.getFirst().getDatabase();
    for (final TypeIndex member : typeIndexes)
      SecurityHelper.checkIndexKeysReadable(database, member);
    if (!SecurityHelper.hasFineGrainedReadRules(database))
      return searchMembers(typeIndexes, queryText, limit, guard, restrictedFields, ridFilter, reuse);
    // a user with read rules: every match is tested before the limit keeps the best ones, so a hidden record neither shows up nor
    // takes the place of a readable one
    return readableOnly(database, searchMembers(typeIndexes, queryText, -1, guard, restrictedFields, ridFilter, null), limit);
  }

  /** Keeps the matches {@code database}'s user may read, the best {@code limit} of them when {@code limit} is not below 1. */
  private static Map<RID, Float> readableOnly(final DatabaseInternal database, final Map<RID, Float> hits, final int limit) {
    final Map<RID, Float> readable = new HashMap<>();
    for (final Map.Entry<RID, Float> hit : hits.entrySet())
      if (SecurityHelper.isRecordReadable(database, hit.getKey()))
        readable.put(hit.getKey(), hit.getValue());
    if (limit < 1 || readable.size() <= limit)
      return readable;
    final List<Map.Entry<RID, Float>> ranked = new ArrayList<>(readable.entrySet());
    ranked.sort(Map.Entry.<RID, Float>comparingByValue().reversed().thenComparing(Map.Entry::getKey));
    final Map<RID, Float> best = new HashMap<>(limit * 2);
    for (int i = 0; i < limit; i++)
      best.put(ranked.get(i).getKey(), ranked.get(i).getValue());
    return best;
  }

  private static Map<RID, Float> searchMembers(final List<TypeIndex> typeIndexes, final String queryText, final int limit,
      final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter, final FullTextPostingsReuse reuse) {
    final int effectiveLimit = limit < 1 ? -1 : limit;
    final List<List<LSMTreeFullTextIndex>> members = new ArrayList<>(typeIndexes.size());
    final List<LSMTreeFullTextIndex> allBuckets = new ArrayList<>();
    for (final TypeIndex member : typeIndexes) {
      final List<LSMTreeFullTextIndex> bucketIndexes = getBucketIndexes(member);
      members.add(bucketIndexes);
      allBuckets.addAll(bucketIndexes);
    }
    if (allBuckets.isEmpty() || (ridFilter != null && ridFilter.acceptsNothing()))
      return Map.of();

    // chosen lazily: a query that is a disjunction of terms holds no fuzzy clause, and its members never ask for it
    FullTextQueryExecutor.FuzzySelection fuzzyExpansions = null;
    final Map<RID, Float> merged = new HashMap<>();
    for (final List<LSMTreeFullTextIndex> bucketIndexes : members) {
      if (bucketIndexes.isEmpty())
        continue;
      final Map<RID, Float> disjunction = FullTextTopKSearch.search(bucketIndexes, queryText, effectiveLimit, guard, restrictedFields,
          ridFilter, reuse);
      if (disjunction != null) {
        merged.putAll(disjunction);
        continue;
      }
      if (fuzzyExpansions == null)
        fuzzyExpansions = FullTextQueryExecutor.selectFuzzyExpansions(allBuckets, queryText, guard, restrictedFields);
      merged.putAll(searchMatchingFirst(bucketIndexes, queryText, effectiveLimit, guard, restrictedFields, ridFilter, fuzzyExpansions));
    }
    return merged;
  }

  /**
   * Resolves the named full-text index and searches it for every match, unbounded. Kept for callers that only have an
   * index name on hand, such as the SEARCH_INDEX SQL function, whose per-row boolean semantics need the full match set.
   *
   * @throws com.arcadedb.exception.SchemaException if no index carries that name
   * @throws InvalidArgumentException               if the index exists but is not a full-text type index
   */
  public static Map<RID, Float> search(final Database database, final String indexName, final String queryText) {
    return search(resolveFullTextIndex(database, indexName), queryText, -1);
  }

  /**
   * Searches every bucket index behind an already-resolved full-text index and returns the matching RIDs with their
   * scores. Any {@code limit} less than 1 (including {@code 0} and any negative value other than {@code -1}) is
   * normalized to {@code -1}, meaning unbounded; the SQL {@code SEARCH_INDEX} function depends on {@code -1}
   * continuing to mean unbounded.
   * <p>
   * BM25 searches spanning several buckets match every bucket first, counting each scoring token's document frequency in the
   * same posting walk, and then score every bucket against those pooled type-wide statistics. This makes scores globally
   * comparable without adding shared counters to the write path and without a dedicated document-frequency scan. The limit is
   * still pushed down after each bucket's candidates are scored; a global top-K is contained in the union of those
   * now-comparable per-bucket top-K sets, so callers still sort and truncate a union of at most {@code buckets * limit}
   * entries.
   * <p>
   * A query that is a disjunction of terms - the common shape of a keyword search - takes {@link FullTextTopKSearch} instead
   * (issue #12458): the postings are read once into primitive arrays, and MaxScore keeps the best {@code limit} against one
   * threshold shared by every bucket, so the answer holds exactly {@code limit} entries (fewer when there are fewer matches), with
   * the scores the general path computes.
   */
  public static Map<RID, Float> search(final TypeIndex typeIndex, final String queryText, final int limit) {
    return search(typeIndex, queryText, limit, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #search(TypeIndex, String, int)} stopping through {@code guard} - checked while the postings are walked, the
   * candidates scored and the per-bucket results merged - when the statement it runs for is terminated or past its deadline.
   * All of a search's work happens before its first row is returned, so no check between rows reaches it (issue #9894).
   */
  public static Map<RID, Float> search(final TypeIndex typeIndex, final String queryText, final int limit,
      final WorkGuard guard) {
    return search(typeIndex, queryText, limit, guard, null, null);
  }

  /**
   * {@link #search(TypeIndex, String, int, WorkGuard)} restricted to some of the indexed properties and to the matches whose
   * RID passes a filter.
   * <p>
   * With {@code restrictedFields} every unqualified clause of the query is searched in those properties only, as the OR of
   * the clause qualified with each of them; a clause the query qualifies itself keeps its field (issue #9910). The scores
   * are those of the equivalent field-qualified query.
   * <p>
   * With a {@code ridFilter} the matches it rejects are dropped before they are scored and before the limit picks the best
   * ones, and a bucket it rejects as a whole is not scored at all (issue #9909). The corpus statistics are still those of
   * every match, so a match scores the same with and without the filter. A filter with a predicate on the records lists each
   * bucket's candidates once its matches are known (issue #11069). A disjunction of terms with a limit is answered by
   * {@link FullTextTopKSearch}, which tests the predicate on the records of a bucket the listing does not decide exactly as their
   * scores would enter the best {@code limit} (issue #15355), so every match it returns passes it; any other search answers such
   * a bucket without the limit, all of its matches the listing keeps, for the caller to test on the records it loads.
   *
   * @param restrictedFields the properties an unqualified clause is searched in, or null for every indexed property
   * @param ridFilter        the filter the matches' RIDs must pass, or null to keep every match
   */
  public static Map<RID, Float> search(final TypeIndex typeIndex, final String queryText, final int limit,
      final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter) {
    return search(typeIndex, queryText, limit, guard, restrictedFields, ridFilter, null);
  }

  /**
   * {@link #search(TypeIndex, String, int, WorkGuard, List, RIDFilter)} taking the postings of a disjunction of terms from
   * {@code reuse} when an earlier search of the same statement read them, and leaving them there when it reads them.
   */
  public static Map<RID, Float> search(final TypeIndex typeIndex, final String queryText, final int limit,
      final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter, final FullTextPostingsReuse reuse) {
    final DatabaseInternal database = typeIndex.getDatabase();
    SecurityHelper.checkIndexKeysReadable(database, typeIndex);
    if (!SecurityHelper.hasFineGrainedReadRules(database))
      return searchBuckets(typeIndex, queryText, limit, guard, restrictedFields, ridFilter, reuse);
    // see the search over several indexes
    return readableOnly(database, searchBuckets(typeIndex, queryText, -1, guard, restrictedFields, ridFilter, null), limit);
  }

  private static Map<RID, Float> searchBuckets(final TypeIndex typeIndex, final String queryText, final int limit,
      final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter, final FullTextPostingsReuse reuse) {
    final int effectiveLimit = limit < 1 ? -1 : limit;
    final List<LSMTreeFullTextIndex> bucketIndexes = getBucketIndexes(typeIndex);
    if (bucketIndexes.isEmpty() || (ridFilter != null && ridFilter.acceptsNothing()))
      return Map.of();

    // A disjunction of terms is answered from the postings alone, read once, with one top-k threshold shared by the buckets
    // (issue #12458); every other query shape matches first and scores after
    final Map<RID, Float> disjunction = FullTextTopKSearch.search(bucketIndexes, queryText, effectiveLimit, guard, restrictedFields,
        ridFilter, reuse);
    if (disjunction != null)
      return disjunction;

    return searchMatchingFirst(bucketIndexes, queryText, effectiveLimit, guard, restrictedFields, ridFilter);
  }

  /**
   * The general path of {@link #search(TypeIndex, String, int, WorkGuard, List, RIDFilter)}, for any query shape: every bucket is
   * matched, then its matches scored. Package-private so a test can hold {@link FullTextTopKSearch} to it.
   */
  static Map<RID, Float> searchMatchingFirst(final List<LSMTreeFullTextIndex> bucketIndexes, final String queryText,
      final int effectiveLimit, final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter) {
    // A fuzzy clause expands to the best terms of the whole type, not to the best ones of each bucket (issue #12462)
    return searchMatchingFirst(bucketIndexes, queryText, effectiveLimit, guard, restrictedFields, ridFilter,
        FullTextQueryExecutor.selectFuzzyExpansions(bucketIndexes, queryText, guard, restrictedFields));
  }

  /**
   * {@link #searchMatchingFirst(List, String, int, WorkGuard, List, RIDFilter)} with the terms each fuzzy clause expands to already
   * chosen, over these buckets or over those of every type of a logical index (issue #12478).
   */
  private static Map<RID, Float> searchMatchingFirst(final List<LSMTreeFullTextIndex> bucketIndexes, final String queryText,
      final int effectiveLimit, final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter,
      final FullTextQueryExecutor.FuzzySelection fuzzyExpansions) {
    if (bucketIndexes.size() > 1 && bucketIndexes.getFirst().isBM25())
      return searchBM25(bucketIndexes, queryText, effectiveLimit, guard, restrictedFields, ridFilter, fuzzyExpansions);

    final Map<RID, Float> allResults = new HashMap<>();

    for (final LSMTreeFullTextIndex ftIndex : bucketIndexes) {
      // A bucket's own BM25 statistics come from its postings, not from its matches: skipping a whole bucket the filter
      // rejects changes no other bucket's scores
      if (ridFilter != null && !ridFilter.acceptsBucket(ftIndex.getAssociatedBucketId()))
        continue;
      try (final IndexCursor cursor = new FullTextQueryExecutor(ftIndex, guard, restrictedFields, ridFilter)
          .withFuzzyExpansions(fuzzyExpansions).search(queryText, effectiveLimit)) {
        mergeCursor(allResults, cursor, guard);
      }
    }

    return allResults;
  }

  private static Map<RID, Float> searchBM25(final List<LSMTreeFullTextIndex> bucketIndexes, final String queryText,
      final int limit, final WorkGuard guard, final List<String> restrictedFields, final RIDFilter ridFilter,
      final FullTextQueryExecutor.FuzzySelection fuzzyExpansions) {
    // Pass one: match each bucket and count every scoring token's document frequency during the same posting walk, so global
    // statistics cost no extra scan. Matching stays bucket-local, preserving Lucene boolean/phrase/wildcard semantics; only the
    // corpus statistics are pooled. Both passes are needed because no bucket can be scored until every bucket has reported its
    // share of each token's document frequency. A bucket the RID filter rejects is matched too: its share of the statistics is
    // what keeps the scores of the others the scores of the unfiltered search.
    final List<FullTextQueryExecutor.BM25QueryMatch> matches = new ArrayList<>(bucketIndexes.size());
    final LinkedHashMap<String, Float> scoringTokens = new LinkedHashMap<>();
    final Map<String, Long> documentFrequencies = new HashMap<>();

    for (final LSMTreeFullTextIndex ftIndex : bucketIndexes) {
      final FullTextQueryExecutor.BM25QueryMatch match = new FullTextQueryExecutor(ftIndex, guard, restrictedFields, null)
          .withFuzzyExpansions(fuzzyExpansions).collectBM25Matches(queryText);
      matches.add(match);
      for (final Map.Entry<String, Float> token : match.scoringTokens().entrySet())
        scoringTokens.merge(token.getKey(), token.getValue(), Math::max);
      // Each bucket reports only the tokens it holds postings for, and a wildcard is expanded against every bucket's own key
      // range, so summing the per-bucket counts yields the type-wide document frequency.
      for (final Map.Entry<String, Long> frequency : match.documentFrequencies().entrySet())
        documentFrequencies.merge(frequency.getKey(), frequency.getValue(), Long::sum);
    }

    capScoringTokens(scoringTokens, documentFrequencies, FullTextQueryExecutor.MAX_EXPANDED_SCORING_TERMS);

    // Pass two: every bucket scores against the same corpus statistics, which is what makes the scores globally comparable.
    final BM25ScoringContext scoringContext = createScoringContext(bucketIndexes, documentFrequencies);
    final Map<RID, Float> allResults = new HashMap<>();
    for (int i = 0; i < bucketIndexes.size(); i++) {
      final LSMTreeFullTextIndex ftIndex = bucketIndexes.get(i);
      Set<RID> candidates = matches.get(i).candidates();
      int bucketLimit = limit;
      if (ridFilter != null) {
        final int bucketId = ftIndex.getAssociatedBucketId();
        if (!ridFilter.acceptsBucket(bucketId))
          continue;
        // A predicate on the records is decided through an index listing no longer than the matches (issue #11069)
        ridFilter.listBucket(bucketId, candidates.size());
        candidates = acceptedBy(ridFilter, candidates, guard);
        if (candidates.isEmpty())
          continue;
        if (!ridFilter.decidesBucket(bucketId))
          // the predicate is left to the records once loaded: the best matches of this bucket could all fail it
          bucketLimit = -1;
      }
      mergeCursor(allResults, ftIndex.scoreBM25WithContext(candidates, scoringTokens, NO_KEYS, bucketLimit, scoringContext, guard),
          guard);
    }

    return allResults;
  }

  private static Set<RID> acceptedBy(final RIDFilter ridFilter, final Set<RID> candidates, final WorkGuard guard) {
    final Set<RID> accepted = new HashSet<>();
    int ticks = 0;
    for (final RID rid : candidates) {
      guard.checkPeriodically(++ticks);
      if (ridFilter.accepts(rid))
        accepted.add(rid);
    }
    return accepted;
  }

  /**
   * Bounds the union of the per-bucket scoring tokens exactly as a single bucket's own cap does: keep the first
   * {@code maxTerms} discovered and drop the rest, so a pathological wildcard expansion cannot grow the scoring pass without
   * limit. Matching already happened, so the result set is unaffected - dropped terms simply stop contributing score. Their
   * document frequencies are dropped too, keeping the context free of statistics it will never consult.
   */
  static void capScoringTokens(final LinkedHashMap<String, Float> scoringTokens,
      final Map<String, Long> documentFrequencies, final int maxTerms) {
    if (scoringTokens.size() <= maxTerms)
      return;

    final Iterator<Map.Entry<String, Float>> tokens = scoringTokens.entrySet().iterator();
    for (int kept = 0; tokens.hasNext(); kept++) {
      final Map.Entry<String, Float> token = tokens.next();
      if (kept >= maxTerms) {
        documentFrequencies.remove(token.getKey());
        tokens.remove();
      }
    }
  }

  /**
   * More Like This over a type's full-text index: the terms of the source documents are selected once, against the document
   * frequencies and document count of every bucket the user may read, and matched in each of them (issue #14748). The score of a
   * record is the number of selected terms it holds.
   */
  public static IndexCursor searchMoreLikeThis(final TypeIndex typeIndex, final Set<RID> sourceRids, final MoreLikeThisConfig config,
      final WorkGuard guard) {
    return searchMoreLikeThis(typeIndex, sourceRids, config, guard, null);
  }

  /**
   * {@link #searchMoreLikeThis(TypeIndex, Set, MoreLikeThisConfig, WorkGuard)} telling {@code check}, if any, the terms selected, so
   * that a record read after the search can be held to them (issue #16121).
   */
  public static IndexCursor searchMoreLikeThis(final TypeIndex typeIndex, final Set<RID> sourceRids, final MoreLikeThisConfig config,
      final WorkGuard guard, final MoreLikeThisRecordCheck check) {
    final DatabaseInternal database = typeIndex.getDatabase();
    SecurityHelper.checkIndexKeysReadable(database, typeIndex);
    final IndexCursor cursor = LSMTreeFullTextIndex.searchMoreLikeThis(getBucketIndexes(typeIndex), sourceRids, config, guard, check);
    if (!SecurityHelper.hasFineGrainedReadRules(database))
      return cursor;
    // a user with read rules gets the matches it may read
    final List<IndexCursorEntry> readable = new ArrayList<>();
    try (cursor) {
      while (cursor.hasNext()) {
        final Identifiable match = cursor.next();
        if (SecurityHelper.isRecordReadable(database, match.getIdentity()))
          readable.add(new IndexCursorEntry(new Object[] {}, match, cursor.getScore()));
      }
    }
    return new TempIndexCursor(readable);
  }

  /**
   * Executes the literal-token lookup used by {@link TypeIndex#get(Object[])} while keeping BM25 scores comparable across bucket
   * indexes. Lucene boolean/wildcard syntax is intentionally not interpreted on this path.
   * <p>
   * A POSITIONAL key over a multi-property index (see {@link LSMTreeFullTextIndex#splitPositionalKey}) is a conjunction over
   * the properties it constrains, so it is answered as one type-wide lookup per property, intersected. The corpus statistics
   * stay type-wide within each of those lookups, which is what keeps the scores comparable (issue #6414).
   */
  public static IndexCursor searchSimple(final TypeIndex typeIndex, final Object[] keys, final int limit) {
    // A caller with no command context: the guard stops a terminated statement (issue #9894)
    return searchSimple(typeIndex, keys, limit, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #searchSimple(TypeIndex, Object[], int)} stopping through {@code guard} - checked while the postings are walked, the
   * matches of the properties intersected and the answer ranked - when the statement it runs for is terminated or past its
   * deadline. The lookup is complete before its first entry is returned, so no check between rows reaches it.
   */
  public static IndexCursor searchSimple(final TypeIndex typeIndex, final Object[] keys, final int limit, final WorkGuard guard) {
    final List<LSMTreeFullTextIndex> bucketIndexes = getBucketIndexes(typeIndex);
    if (bucketIndexes.isEmpty())
      return new TempIndexCursor(List.of());
    if (!bucketIndexes.getFirst().isBM25())
      throw new IllegalArgumentException("searchSimple requires a BM25 full-text index");

    final int effectiveLimit = limit < 1 ? -1 : limit;

    final List<Object[]> perProperty = LSMTreeFullTextIndex.splitPositionalKey(typeIndex.getPropertyNames(), keys);
    if (perProperty != null) {
      // Collect the scoring tokens for EVERY constrained property first, so the corpus statistics that are the same for
      // all of them - totalDocs, avgDocLength, and each token's document frequency - are computed once for their union,
      // rather than once per property (issue #6436). Only the per-property posting walk that follows still runs once per
      // property: it is what intersectPerProperty needs to answer the conjunction, and it is the irreducible work.
      // Each property's token map is kept keyed by its propertyKey array (the same instance intersectPerProperty hands
      // back to the lookup below) so the per-property text analysis in getSimpleQueryTokenBoosts runs once, not twice.
      final LinkedHashMap<String, Float> unionScoringTokens = new LinkedHashMap<>();
      final Map<Object[], Map<String, Float>> tokensByProperty = new IdentityHashMap<>();
      final LSMTreeFullTextIndex.LookupBudget budget = new LSMTreeFullTextIndex.LookupBudget();
      for (final Object[] propertyKey : perProperty) {
        final Map<String, Float> propertyTokens = bucketIndexes.getFirst().getSimpleQueryTokenBoosts(propertyKey, budget);
        tokensByProperty.put(propertyKey, propertyTokens);
        for (final Map.Entry<String, Float> token : propertyTokens.entrySet())
          unionScoringTokens.merge(token.getKey(), token.getValue(), Math::max);
      }

      final BM25ScoringContext scoringContext = createScoringContext(bucketIndexes,
          scanDocumentFrequencies(bucketIndexes, unionScoringTokens, guard));

      return LSMTreeFullTextIndex.rankedCursor(
          LSMTreeFullTextIndex.intersectPerProperty(perProperty, propertyKey -> scoreAcrossBuckets(bucketIndexes,
              tokensByProperty.get(propertyKey), propertyKey, -1, scoringContext, guard), guard),
          keys, effectiveLimit, guard);
    }

    final Map<String, Float> scoringTokens = bucketIndexes.getFirst().getSimpleQueryTokenBoosts(keys);
    final BM25ScoringContext scoringContext = createScoringContext(bucketIndexes,
        scanDocumentFrequencies(bucketIndexes, scoringTokens, guard));

    return scoreAcrossBuckets(bucketIndexes, scoringTokens, keys, effectiveLimit, scoringContext, guard);
  }

  /**
   * Scores every bucket of the type against one already-built corpus-wide context and merges the per-bucket results into
   * a single ranked cursor. Shared by {@link #searchSimple}'s single-property path and the per-property lookup a
   * conjunction runs through {@link LSMTreeFullTextIndex#intersectPerProperty}.
   */
  private static IndexCursor scoreAcrossBuckets(final List<LSMTreeFullTextIndex> bucketIndexes,
      final Map<String, Float> scoringTokens, final Object[] keys, final int limit, final BM25ScoringContext scoringContext,
      final WorkGuard guard) {
    final Map<RID, Float> allResults = new HashMap<>();
    for (final LSMTreeFullTextIndex ftIndex : bucketIndexes)
      mergeCursor(allResults, ftIndex.scoreBM25WithContext(null, scoringTokens, keys, limit, scoringContext, guard), guard);

    return LSMTreeFullTextIndex.rankedCursor(allResults, keys, limit, guard);
  }

  /**
   * Returns a type-wide BM25 scoring explanation for SQL EXPLAIN/PROFILE. Wildcard expansions are discovered across every bucket,
   * but at most 64 terms are scanned for the detailed breakdown.
   */
  public static JSONObject explainScoring(final TypeIndex typeIndex, final String queryText) {
    return explainScoring(typeIndex, queryText, null);
  }

  /**
   * {@link #explainScoring(TypeIndex, String)} for a query whose unqualified clauses are restricted to some of the indexed
   * properties (see {@link #search(TypeIndex, String, int, WorkGuard, List, RIDFilter)}).
   */
  public static JSONObject explainScoring(final TypeIndex typeIndex, final String queryText, final List<String> restrictedFields) {
    return explainScoring(typeIndex, queryText, restrictedFields, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #explainScoring(TypeIndex, String, List)} stopping through {@code guard} while the terms are expanded and their
   * postings counted, when the statement it runs for is terminated or past its deadline.
   */
  public static JSONObject explainScoring(final TypeIndex typeIndex, final String queryText, final List<String> restrictedFields,
      final WorkGuard guard) {
    final List<LSMTreeFullTextIndex> bucketIndexes = getBucketIndexes(typeIndex);
    if (bucketIndexes.isEmpty() || !bucketIndexes.getFirst().isBM25())
      return null;

    final Map<String, Float> allTokens = collectScoringTokens(bucketIndexes, queryText, restrictedFields,
        FullTextQueryExecutor.MAX_EXPANDED_SCORING_TERMS, guard);
    final Map<String, Float> shownTokens = firstTokens(allTokens, MAX_EXPLAIN_TERMS);
    final BM25ScoringContext context = createScoringContext(bucketIndexes,
        scanDocumentFrequencies(bucketIndexes, shownTokens, guard));
    final FullTextIndexMetadata metadata = bucketIndexes.getFirst().getFullTextMetadata();

    final boolean wholeCorpus = bucketIndexes.getFirst().isCorpusReadable();
    final JSONObject explain = new JSONObject()
        .put("similarity", FullTextIndexMetadata.SIMILARITY_BM25)
        .put("k1", metadata.getBm25K1())
        .put("b", context.b())
        .put("totalDocs", context.totalDocs());
    if (wholeCorpus)
      explain.put("avgDocLength", context.avgDocLength());
    explain.put("bucketCount", bucketIndexes.size())
        .put("corpusScope", wholeCorpus ? "type" : "readable")
        .put("note", wholeCorpus ? "statistics are type-wide; BM25 scores are comparable across all bucket indexes" :
            "statistics cover the buckets this user may read, with no document length normalization; "
                + "BM25 scores are comparable across them");

    if (allTokens.size() > shownTokens.size()) {
      explain.put("termsTruncated", true);
      explain.put("termsOmitted", allTokens.size() - shownTokens.size());
      explain.put("termsShown", shownTokens.size());
    }

    final JSONArray terms = new JSONArray();
    for (final Map.Entry<String, Float> token : shownTokens.entrySet()) {
      final long df = context.documentFrequency(token.getKey());
      terms.put(new JSONObject()
          .put("term", token.getKey())
          .put("df", df)
          .put("idf", BM25Scorer.idf(context.totalDocs(), df))
          .put("boost", token.getValue()));
    }
    explain.put("terms", terms);
    return explain;
  }

  /**
   * The bucket indexes a search walks: those of the buckets the user bound to this thread may read. Every entry point goes through
   * here, so what a user may not read is neither matched nor counted, and a wildcard is not expanded over the terms only such a
   * bucket holds.
   */
  static List<LSMTreeFullTextIndex> getBucketIndexes(final TypeIndex typeIndex) {
    // No scan answers a search, whose terms and scores are the index's (issue #14689)
    typeIndex.requireVisibleToTransaction();
    final List<LSMTreeFullTextIndex> indexes = new ArrayList<>();
    for (final Index bucketIndex : typeIndex.getIndexesOnBuckets())
      if (bucketIndex instanceof final LSMTreeFullTextIndex ftIndex && ftIndex.isBucketReadable())
        indexes.add(ftIndex);
    return indexes;
  }

  private static Map<String, Float> collectScoringTokens(final List<LSMTreeFullTextIndex> bucketIndexes,
      final String queryText, final List<String> restrictedFields, final int maxTerms, final WorkGuard guard) {
    final TreeMap<String, Float> tokens = new TreeMap<>();
    final FullTextQueryExecutor.FuzzySelection fuzzyExpansions = FullTextQueryExecutor.selectFuzzyExpansions(bucketIndexes, queryText,
        guard, restrictedFields);
    for (final LSMTreeFullTextIndex ftIndex : bucketIndexes)
      for (final Map.Entry<String, Float> token : new FullTextQueryExecutor(ftIndex, guard, restrictedFields, null)
          .withFuzzyExpansions(fuzzyExpansions).collectScoringTokens(queryText).entrySet())
        tokens.merge(token.getKey(), token.getValue(), Math::max);

    while (tokens.size() > maxTerms)
      tokens.pollLastEntry();
    return tokens;
  }

  private static Map<String, Float> firstTokens(final Map<String, Float> tokens, final int limit) {
    if (tokens.size() <= limit)
      return tokens;

    final TreeMap<String, Float> first = new TreeMap<>();
    for (final Map.Entry<String, Float> token : tokens.entrySet()) {
      if (first.size() >= limit)
        break;
      first.put(token.getKey(), token.getValue());
    }
    return first;
  }

  static BM25ScoringContext createScoringContext(final List<LSMTreeFullTextIndex> bucketIndexes,
      final Map<String, Long> documentFrequencies) {
    final LSMTreeFullTextIndex first = bucketIndexes.getFirst();
    first.ensureTypeWideBM25Counters();

    // Both counters are clamped to the neutral values BM25 uses when no statistics are available. A type whose indexed
    // properties analyze to no tokens counts every document but sums a zero length, leaving a zero average that would
    // otherwise be rejected by BM25ScoringContext; length normalization is meaningless for such a corpus anyway. The average
    // goes through the scorer's own rule and not a floor of 1.0: a corpus averaging less than one token per document (most of
    // them empty) normalizes by its real average here exactly as on the bucket-level path (issue #10735).
    // A user who may not read the whole corpus counts the documents of the buckets it walks, as the frequencies it is handed do. No
    // counter keeps the lengths of one bucket, so there is no average of those buckets: the documents are not normalized by length
    final boolean wholeCorpus = first.isCorpusReadable();
    return new BM25ScoringContext(Math.max(1L, wholeCorpus ? first.getTypeWideDocumentCount() : documentsOf(bucketIndexes)),
        wholeCorpus ? BM25Scorer.lengthNormalizer(first.getTypeWideAverageDocumentLength()) : 1.0,
        first.resolveLengthNormalization(wholeCorpus), documentFrequencies);
  }

  static long documentsOf(final List<LSMTreeFullTextIndex> bucketIndexes) {
    long documents = 0L;
    for (final LSMTreeFullTextIndex ftIndex : bucketIndexes)
      documents += ftIndex.getBucketDocumentCount();
    return documents;
  }

  /**
   * Counts type-wide document frequencies with a dedicated posting scan, one scan per token per bucket. Used by the entry
   * points that have no matching pass to fold the counting into: the literal {@link #searchSimple} lookup, whose scoring pass
   * visits only the tokens it was handed, {@link #explainScoring}, and the scoring of single records ({@link FullTextRecordScorer}).
   */
  static Map<String, Long> scanDocumentFrequencies(final List<LSMTreeFullTextIndex> bucketIndexes,
      final Map<String, Float> scoringTokens, final WorkGuard guard) {
    documentFrequencyScanInvocations.incrementAndGet();
    guard.check();
    final Map<String, Long> documentFrequencies = new HashMap<>();
    int ticks = 0;
    for (final String token : scoringTokens.keySet()) {
      long df = 0L;
      for (final LSMTreeFullTextIndex ftIndex : bucketIndexes) {
        try (final IndexCursor postings = ftIndex.getPostings(token)) {
          while (postings.hasNext()) {
            guard.checkPeriodically(++ticks);
            // a deletion marker carries a negative bucket id: it is not a live document
            if (postings.next().getIdentity().getBucketId() >= 0)
              ++df;
          }
        }
      }
      documentFrequencies.put(token, df);
    }
    return documentFrequencies;
  }

  private static void mergeCursor(final Map<RID, Float> target, final IndexCursor cursor, final WorkGuard guard) {
    int ticks = 0;
    while (cursor.hasNext()) {
      guard.checkPeriodically(++ticks);
      final Identifiable match = cursor.next();
      target.put(canonicalRID(match.getIdentity()), cursor.getFloatScore());
    }
  }


  private static RID canonicalRID(final RID rid) {
    return rid instanceof final FullTextPostingRID posting ?
        new DatabaseRID(posting.getBoundDatabase(), posting) : rid;
  }

  /**
   * Returns the similarity the index scores with: {@link FullTextIndexMetadata#SIMILARITY_BM25} or
   * {@link FullTextIndexMetadata#SIMILARITY_CLASSIC}. Indexes persisted before BM25 support load as CLASSIC.
   */
  public static String getSimilarity(final TypeIndex typeIndex) {
    for (final Index bucketIndex : typeIndex.getIndexesOnBuckets())
      if (bucketIndex instanceof final LSMTreeFullTextIndex ftIndex)
        return ftIndex.isBM25() ? FullTextIndexMetadata.SIMILARITY_BM25 : FullTextIndexMetadata.SIMILARITY_CLASSIC;

    return FullTextIndexMetadata.SIMILARITY_CLASSIC;
  }

  /**
   * Returns the sorted names of the full-text indexes of the database the caller may see: those of the types the user bound to the
   * database's context may read. No bound user (embedded usage or an internal caller) sees every index. A Cypher TEXT index is not
   * listed: it is no full-text index to search (see {@link #requireNotTextIndex}), so a search that picks "the full-text index of the
   * type" never picks it, and a refusal never offers it as an alternative (issue #15231).
   */
  public static List<String> listFullTextIndexes(final Database database) {
    final List<String> names = new ArrayList<>();
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);

    for (final Index index : database.getSchema().getIndexes())
      if (index instanceof final TypeIndex typeIndex && typeIndex.getType() == Schema.INDEX_TYPE.FULL_TEXT
          && !TextTrigramAnalyzer.isTextIndex(typeIndex) && SecurityHelper.canAccessIndex(database, user, typeIndex))
        names.add(typeIndex.getName());

    Collections.sort(names);
    return names;
  }

  /**
   * Like {@link #resolveFullTextIndex(Database, String)}, for a caller that answers the name to whoever supplied it: an index of a
   * type the user bound to the database's context may not read is answered as one that does not exist, whatever its kind.
   *
   * @throws SchemaException          if no index the caller may see carries that name
   * @throws InvalidArgumentException if the index exists but is not a full-text type index
   */
  public static TypeIndex resolveReadableFullTextIndex(final Database database, final String indexName) {
    final TypeIndex typeIndex;
    try {
      typeIndex = resolveFullTextIndex(database, indexName);
    } catch (final CommandExecutionException e) {
      throwIfNotVisible(database, indexName);
      throw e;
    }
    if (!SecurityHelper.isReadable(database, typeIndex))
      throw indexNotFound(indexName);
    return typeIndex;
  }

  /**
   * Like {@link #resolveFullTextIndexes(Database, String)}, with the rule of {@link #resolveReadableFullTextIndex}: a name that
   * designates only indexes of types the caller may not read, one index or an index over several types, is answered as missing.
   * An index over several types of which the caller may read at least one keeps all of its per-type indexes.
   *
   * @throws SchemaException           if no index the caller may see carries that name
   * @throws InvalidArgumentException  if the index exists but is not a full-text type index
   * @throws CommandExecutionException if the name is a logical index none of whose per-type indexes is left
   */
  public static List<TypeIndex> resolveReadableFullTextIndexes(final Database database, final String indexName) {
    final List<TypeIndex> typeIndexes;
    try {
      typeIndexes = resolveFullTextIndexes(database, indexName);
    } catch (final CommandExecutionException e) {
      throwIfNotVisible(database, indexName);
      throw e;
    }
    if (!SecurityHelper.isAnyReadable(database, typeIndexes))
      throw indexNotFound(indexName);
    return typeIndexes;
  }

  /** Raises the refusal of a missing index when {@code indexName} designates only indexes of types the caller may not read. */
  private static void throwIfNotVisible(final Database database, final String indexName) {
    final Schema schema = database.getSchema();
    final List<? extends Index> designated = schema.existsIndex(indexName) ?
        List.of(schema.getIndexByName(indexName)) :
        MultiTypeIndexes.resolve(schema, indexName);
    if (designated != null && !SecurityHelper.isAnyReadable(database, designated))
      throw indexNotFound(indexName);
  }

  private static SchemaException indexNotFound(final String indexName) {
    return new SchemaException("Index with name '" + indexName + "' was not found");
  }
}
