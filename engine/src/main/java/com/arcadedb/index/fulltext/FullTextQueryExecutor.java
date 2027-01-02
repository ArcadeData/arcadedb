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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.lsm.LSMTreeIndexPostings;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.fulltext.FullTextQueryParsers.RegexpClause;
import com.arcadedb.index.fulltext.FullTextQueryParsers.WildcardClause;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.RIDFilter;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.TimeBoundRegex;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.index.Term;
import org.apache.lucene.queryparser.classic.ParseException;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.logging.Level;
import java.util.regex.Pattern;

/**
 * Executes Lucene queries against an LSMTreeFullTextIndex.
 * Translates parsed Lucene Query objects into LSM-Tree lookups.
 * <p>
 * Supports advanced query syntax including:
 * <ul>
 *   <li>Boolean operators: AND (+), OR, NOT (-)</li>
 *   <li>Phrase queries: "java programming"</li>
 *   <li>Wildcards: java* (suffix), *java (prefix if enabled)</li>
 *   <li>Field-specific search: field:value</li>
 * </ul>
 * <p>
 * NOT thread-safe: an instance carries per-query mutable state (the collected scoring tokens, the current caret boost, and the
 * exclusion/tokens-only flags) for the duration of one search. Create a new instance per search and do not share it across
 * threads. {@code resetState()} runs at each public entry point as a defensive guard against accidental sequential reuse on the
 * same thread; it does NOT make the instance safe for concurrent reuse. (The Lucene QueryParser is likewise rebuilt per call.)
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class FullTextQueryExecutor {
  /**
   * The Lucene {@link QueryParser} default field, i.e. the field a query term targets when it is not field-qualified. Internally
   * it means "unqualified": such a term is matched against the unprefixed posting (the only field of a single-property index, or
   * the field-agnostic entry of a multi-property index) and receives no per-field boost.
   * <p>
   * It is a deliberately non-identifier sentinel (not a plausible property name) so it cannot collide with a real field. Whether a
   * parsed query field is unqualified is decided by {@link #isUnqualified(String)}, which is index-aware and so also handles a
   * single-property index whose sole property happens to equal a user's field qualifier - the former {@code "content"} sentinel
   * silently mis-scored a {@code content:term} clause on a multi-property index that owned a real {@code content} field.
   */
  static final String DEFAULT_FIELD = "__arcadedb_default_field__";

  /**
   * Safety cap on the number of distinct scoring tokens a single query may accumulate. Wildcard / prefix / fuzzy clauses expand
   * to one scoring token per matched term, and each token costs one posting-list scan in the BM25 re-rank pass; an extreme
   * expansion (e.g. {@code a*} on a huge vocabulary) could otherwise make a single query arbitrarily expensive. Beyond the cap,
   * matching still proceeds (the result set stays correct) but additional terms no longer contribute to the BM25 score.
   */
  static final int MAX_EXPANDED_SCORING_TERMS = 4096;

  /**
   * Result-universe size above which a pure-negative query (only MUST_NOT clauses, which must materialize the whole index to form
   * the complement) logs a throttled WARNING so operators notice the O(index) cost.
   */
  static final int PURE_NEGATIVE_WARN_THRESHOLD = 100_000;

  /** {@link RecordCheck#decide}: the record does not match the query. */
  static final byte NO        = 0;
  /** {@link RecordCheck#decide}: the record matches the query. */
  static final byte YES       = 1;
  /** {@link RecordCheck#decide}: the postings of the record do not tell. */
  static final byte UNDECIDED = 2;

  /** Characters of keys measured against a fuzzy term between two checks of the work guard (see {@link #chargeCharacters}). */
  private static final int GUARD_CHARACTERS_PER_CHECK = 65_536;

  private final LSMTreeFullTextIndex   index;
  private final Analyzer               analyzer;
  private final FullTextIndexMetadata  metadata;
  // Stops the posting walks and the score accumulation of a statement that was terminated or ran past its deadline (issue
  // #9894): all of a search's work happens before its first row, so no check of the executor between rows can reach it.
  private final WorkGuard              guard;
  private       int                    guardTicks;
  private       long                   guardCharacters;
  // Cached once: the indexed property names don't change during a query, but isUnqualified() is consulted per matched term.
  private final List<String>           propertyNames;
  /**
   * The fields an unqualified clause is restricted to, or null to search it across every indexed property (issue #9910).
   */
  private final String[]               restrictedFields;
  /** Decides the matches on their RIDs before they are scored, or null to keep every match (issue #9909). */
  private final RIDFilter              ridFilter;
  /**
   * Per fuzzy clause, the terms of this bucket it expands to, with their postings, chosen across every bucket searched by
   * {@link #selectFuzzyExpansions}; or null, and for a clause the map does not hold, the clause chooses them in this bucket alone
   * (issues #12462 and #12523).
   */
  private       Map<FuzzyQuery, List<FuzzyExpansion>> chosenFuzzyExpansions;

  // BM25 scoring (issue #4687): the positive scoring tokens collected during matching, mapped to their field boost. Populated
  // only when the index uses BM25 similarity and only for positive clauses (never for MUST_NOT exclusion). A new executor is
  // created per search, so these instance fields are not shared across queries.
  private final Map<String, Float> scoringTokens       = new HashMap<>();
  // Document frequency of each scoring token within this bucket, counted during the same posting walk that collects the
  // matches. A type-wide search sums these across buckets instead of re-scanning every posting list to derive df.
  private final Map<String, Long>  documentFrequencies = new HashMap<>();
  private       boolean            collectingExclusion = false;
  // When true, matching runs only to capture the scoring tokens (used by EXPLAIN/PROFILE): per-document score accumulation is
  // skipped so no document set is materialized. Token discovery for wildcard/prefix/fuzzy still scans the index as needed.
  private       boolean            tokensOnly          = false;
  // The compounded caret boost (e.g. `title:java^3`) of the BoostQuery currently being descended, multiplied into recorded
  // scoring tokens. Lucene's QueryParser already parses `^` into a BoostQuery; this is where that boost takes effect for BM25.
  private       float              currentBoost        = 1.0f;

  // Throttle for the scoring-token-cap WARNING. A new executor is created per query, so a per-query flag would still log on every
  // execution of a repeated huge wildcard; this static throttle bounds it to once per window across the JVM (matching the 60s
  // saturation-warning pattern used by the engine's thread pools). It is JVM-wide / shared across all indexes: a pathological
  // wildcard on one index can suppress the warning for another for the window - an acceptable trade-off for a diagnostic log.
  private static final long       EXPANSION_WARN_THROTTLE_MS = 60_000L;
  private static final AtomicLong lastExpansionWarnMs        = new AtomicLong(0L);
  // Same 60s throttle for the pure-negative full-index-scan WARNING (also JVM-wide / shared across indexes).
  private static final AtomicLong lastPureNegativeWarnMs     = new AtomicLong(0L);

  // Test-only: the postings the walks of the index read, added once per walk. Nothing in production reads it; it exists so a
  // regression test can assert a fuzzy clause reads its postings once (issue #12523). Safe to assert on only because this module's
  // tests run sequentially in one fork, as FullTextSearch's own test counter.
  private static final AtomicLong postingsRead = new AtomicLong();

  /** The order {@link #collectFuzzyMatches} matches the expansions in: the escaped keys first, then the plain ones, in key order. */
  private static final Comparator<FuzzyExpansion> INDEX_WALK_ORDER = (a, b) -> {
    final boolean aEscaped = isEscapedKey(a.key());
    final boolean bEscaped = isEscapedKey(b.key());
    if (aEscaped != bEscaped)
      return aEscaped ? -1 : 1;
    return compareCodePoints(a.key(), b.key());
  };

  static long getPostingsReadForTesting() {
    return postingsRead.get();
  }

  static void resetPostingsReadForTesting() {
    postingsRead.set(0L);
  }

  /**
   * Bucket-local documents that satisfy a parsed query, plus the positive terms that contribute to BM25 scoring. The match set
   * preserves all Lucene boolean/phrase/wildcard semantics; {@link FullTextSearch} combines these bucket-local matches and
   * re-scores them with type-wide corpus statistics.
   */
  record BM25QueryMatch(Set<RID> candidates, Map<String, Float> scoringTokens, Map<String, Long> documentFrequencies) {
  }

  /**
   * Creates a new FullTextQueryExecutor for the given index.
   *
   * @param index the full-text index to search
   */
  public FullTextQueryExecutor(final LSMTreeFullTextIndex index) {
    this(index, WorkGuard.forCommandDeadline(null));
  }

  /**
   * Creates a new FullTextQueryExecutor for the given index, whose posting walks abort through {@code guard}.
   *
   * @param index the full-text index to search
   * @param guard checked periodically while the postings are walked and the matches combined
   */
  public FullTextQueryExecutor(final LSMTreeFullTextIndex index, final WorkGuard guard) {
    this(index, guard, null, null);
  }

  /**
   * @param restrictedFields the indexed properties an unqualified clause is searched in, each clause becoming an OR of the
   *                         same clause qualified with each of them, or null to search it across every indexed property.
   *                         An explicitly qualified clause keeps its own field (issue #9910)
   * @param ridFilter        decides the matches on their RIDs before they are scored or limited, or null (issue #9909)
   */
  public FullTextQueryExecutor(final LSMTreeFullTextIndex index, final WorkGuard guard, final List<String> restrictedFields,
      final RIDFilter ridFilter) {
    this.index = index;
    this.guard = guard;
    // a clause qualified to a property with an analyzer of its own is analyzed with it (issue #12163)
    this.analyzer = index.getParserAnalyzer();
    this.metadata = index.getFullTextMetadata();
    this.propertyNames = index.getPropertyNames();
    this.restrictedFields = restrictedFields != null ? restrictedFields.toArray(new String[0]) : null;
    this.ridFilter = ridFilter;
  }

  /**
   * Makes each fuzzy clause expand to the terms chosen for it across the buckets searched (see {@link #selectFuzzyExpansions}),
   * rather than to the best ones of this bucket alone: the cap on the expansions is the one of the whole search, as it is the whole
   * index's in Lucene (issues #12462 and #12478). The selection carries the postings of the chosen terms, so they are not read again.
   *
   * @param selection the expansions chosen for the query, or null to choose them in this bucket
   */
  FullTextQueryExecutor withFuzzyExpansions(final FuzzySelection selection) {
    this.chosenFuzzyExpansions = selection != null ? selection.of(index) : null;
    return this;
  }

  /**
   * Creates a new QueryParser configured for this index.
   * QueryParser is not thread-safe, so we create a new instance per search.
   *
   * @return a configured QueryParser
   */
  private QueryParser createQueryParser() {
    // Restricted to some fields, an unqualified clause is expanded by Lucene's own parser into the OR of that clause over
    // each of them - a term, a phrase, a prefix, a wildcard and a fuzzy term alike - which the collectors below then look up
    // under the field-qualified keys the index stores for a multi-property index (issue #9910)
    final QueryParser parser = FullTextQueryParsers.create(DEFAULT_FIELD, restrictedFields, analyzer);
    if (metadata != null) {
      parser.setAllowLeadingWildcard(metadata.isAllowLeadingWildcard());
      if ("AND".equalsIgnoreCase(metadata.getDefaultOperator())) {
        parser.setDefaultOperator(QueryParser.Operator.AND);
      }
    }
    return parser;
  }

  /**
   * Searches the index using Lucene query syntax.
   *
   * @param queryString the query string in Lucene syntax
   * @param limit       maximum number of results to return (-1 for unlimited)
   * @return cursor with matching documents, sorted by score descending
   */
  public IndexCursor search(final String queryString, final int limit) {
    guard.check();
    resetState();
    return executeQuery(parseQuery(queryString), limit);
  }

  /**
   * Resets the per-query matching state. An executor is meant to be used for a single search, but resetting at each public entry
   * point guarantees no state leaks between calls even if one is reused.
   */
  private void resetState() {
    scoringTokens.clear();
    documentFrequencies.clear();
    collectingExclusion = false;
    tokensOnly = false;
    currentBoost = 1.0f;
  }

  /**
   * Runs only the query's matching logic (no scoring) to collect the scoring tokens, then returns the index's query-level BM25
   * scoring explanation (similarity, k1/b, N, avgdl, and per-term df/idf/boost). Surfaced by {@code EXPLAIN}/{@code PROFILE}.
   *
   * @param queryString the query string in Lucene syntax
   */
  public JSONObject explainScoring(final String queryString) {
    return index.explainScoring(collectScoringTokens(queryString));
  }

  /**
   * Parses a query and discovers its positive scoring terms without materializing matching documents. Package-private so the
   * type-wide coordinator can union wildcard/fuzzy expansions from every bucket before computing global document frequencies.
   */
  Map<String, Float> collectScoringTokens(final String queryString) {
    resetState();
    collectTokensOnly(parseQuery(queryString));
    return Map.copyOf(scoringTokens);
  }

  private void collectTokensOnly(final Query query) {
    tokensOnly = true;
    try {
      // The score map stays empty in tokens-only mode; we only need the captured scoringTokens.
      collectMatches(query, new HashMap<>());
    } finally {
      tokensOnly = false;
    }
  }

  /**
   * Decides whether one record matches a query from the stored keys of that record's own postings (issue #11683).
   */
  @FunctionalInterface
  interface RecordMatcher {
    /**
     * @param keys the stored keys the record has a posting under
     */
    boolean matches(Set<String> keys);
  }

  /**
   * A query decided on one record's postings (see {@link #recordQuery}), with the scoring tokens in the order the BM25 pass of
   * this bucket sums them.
   */
  record RecordQuery(RecordMatcher matcher, Map<String, Float> scoringTokens) {
  }

  /**
   * The query as {@link #collectQueryMatches} decides it, for one record at a time, or null when a clause of it is not decided by
   * the record alone (issue #11683): a wildcard, prefix, fuzzy or regexp clause matches the keys of the whole index, and a group
   * made only of MUST_NOT clauses answers every record the bucket's index holds less their matches.
   * <p>
   * The scoring tokens are this executor's own map in its iteration order, which is the order {@link #executeQuery} hands it to
   * the BM25 pass: the tokens-only walk records the same tokens in the same order as the matching walk, since both visit the
   * positive clauses in order and the matching walk records nothing while it collects the MUST_NOT clauses.
   */
  RecordQuery recordQuery(final String queryString) {
    resetState();
    final Query query = parseQuery(queryString);
    final RecordMatcher matcher = recordMatcher(query);
    if (matcher == null)
      return null;
    collectTokensOnly(query);
    return new RecordQuery(matcher, new LinkedHashMap<>(scoringTokens));
  }

  /** {@link #collectMatches} for one record, or null for a query it cannot decide on the record alone. */
  private RecordMatcher recordMatcher(final Query query) {
    if (query instanceof final BooleanQuery bq) {
      final List<RecordMatcher> exclusions = new ArrayList<>();
      final List<RecordMatcher> musts = new ArrayList<>();
      final List<RecordMatcher> shoulds = new ArrayList<>();
      for (final BooleanClause clause : bq.clauses()) {
        // collectMatches ignores a FILTER clause: no parser of ours writes one, so it is left to the index
        final RecordMatcher matcher = clause.occur() == BooleanClause.Occur.FILTER ? null : recordMatcher(clause.query());
        if (matcher == null)
          return null;
        switch (clause.occur()) {
          case MUST_NOT -> exclusions.add(matcher);
          case MUST -> musts.add(matcher);
          default -> shoulds.add(matcher);
        }
      }
      // A group made only of MUST_NOT clauses answers every record the bucket's index holds less what they match, and whether a
      // record is among those is not told by its postings (one whose value analyzes to no token has none)
      if (musts.isEmpty() && shoulds.isEmpty())
        return null;
      // as collectMatches decides a group: its MUST clauses, or else one of its SHOULD clauses, and none of its MUST_NOT clauses
      final boolean conjunction = !musts.isEmpty();
      return keys -> {
        if (conjunction) {
          for (final RecordMatcher must : musts)
            if (!must.matches(keys))
              return false;
        } else {
          boolean any = false;
          for (int i = 0; i < shoulds.size() && !any; i++)
            any = shoulds.get(i).matches(keys);
          if (!any)
            return false;
        }
        for (final RecordMatcher exclusion : exclusions)
          if (exclusion.matches(keys))
            return false;
        return true;
      };
    }
    if (query instanceof final BoostQuery bq)
      return recordMatcher(bq.getQuery());
    if (query instanceof final TermQuery tq) {
      final String key = buildSearchKey(tq.getTerm().field(), tq.getTerm().text());
      return keys -> keys.contains(key);
    }
    if (query instanceof final PhraseQuery pq) {
      final Term[] terms = pq.getTerms();
      if (terms.length > 1)
        // the positions of the terms are not among the keys of the record's postings (issue #12165)
        return null;
      final String[] phraseKeys = new String[terms.length];
      for (int i = 0; i < terms.length; i++)
        phraseKeys[i] = buildSearchKey(terms[i].field(), terms[i].text());
      return keys -> {
        if (phraseKeys.length == 0)
          return false;
        for (final String key : phraseKeys)
          if (!keys.contains(key))
            return false;
        return true;
      };
    }
    return null;
  }

  /**
   * What the index would write for one record: the stored keys of its postings, and the indexed values they come from, one array per
   * key {@link com.arcadedb.database.DocumentIndexer#forEachIndexKey} hands out, which a phrase is looked for in.
   */
  static final class RecordImage {
    final Set<String>    keys   = new HashSet<>();
    final List<Object[]> values = new ArrayList<>(1);

    void clear() {
      keys.clear();
      values.clear();
    }
  }

  /**
   * Decides whether one record matches a query, clause by clause as {@link #collectMatches} decides it on the index, from what the
   * index would write for the record (issue #16074). Unlike {@link RecordMatcher}, which the scorer of a record needs exact and
   * gives up on otherwise, it decides every clause: a prefix, a wildcard, a fuzzy term and a regexp on the keys of the record, a
   * phrase on the positions of its tokens, and a group made only of MUST_NOT clauses by exclusion.
   */
  @FunctionalInterface
  interface RecordCheck {
    /** @return {@link #YES}, {@link #NO} or {@link #UNDECIDED} */
    byte decide(RecordImage record);
  }

  /**
   * The terms a fuzzy clause expands to across the buckets searched: their stored keys, the cap of the clause, and the worst of them
   * once the cap is reached.
   */
  record FuzzyChoice(Set<String> keys, int max, FuzzyExpansion worst) {
    /**
     * Whether a term of a record is one the clause matches: one of the terms chosen, or one that would be chosen were the record in
     * the index. A record read after the index was (a commit in between, or older pages of a REPEATABLE_READ transaction) can hold a
     * term the index did not have then.
     */
    boolean holds(final String key, final String token, final float boost) {
      return keys.contains(key) || keys.size() < max || BEST_EXPANSION_FIRST.compare(new FuzzyExpansion(key, token, boost, null),
          worst) < 0;
    }
  }

  /**
   * For every fuzzy clause of a query, the terms it expands to across {@code bucketIndexes}, chosen as
   * {@link #selectFuzzyExpansions} chooses them for a search over those buckets, and as a single bucket chooses its own.
   */
  static Map<FuzzyQuery, FuzzyChoice> chooseFuzzyTerms(final List<LSMTreeFullTextIndex> bucketIndexes, final String queryText,
      final WorkGuard guard, final List<String> restrictedFields) {
    final List<FullTextQueryExecutor> executors = new ArrayList<>(bucketIndexes.size());
    final List<List<FuzzyQuery>> clausesByBucket = new ArrayList<>(bucketIndexes.size());
    final Map<FuzzyQuery, Integer> caps = new LinkedHashMap<>();
    for (final LSMTreeFullTextIndex ftIndex : bucketIndexes) {
      final FullTextQueryExecutor executor = new FullTextQueryExecutor(ftIndex, guard, restrictedFields, null);
      final List<FuzzyQuery> clauses = new ArrayList<>();
      collectFuzzyQueries(executor.parseQuery(queryText), clauses);
      executors.add(executor);
      clausesByBucket.add(clauses);
      for (final FuzzyQuery clause : clauses)
        caps.merge(clause, executor.maxExpansions(), Math::max);
    }

    final Map<FuzzyQuery, FuzzyChoice> choices = new HashMap<>();
    for (final Map.Entry<FuzzyQuery, Integer> clause : caps.entrySet()) {
      final int max = clause.getValue();
      final Map<String, FuzzyExpansion> union = new HashMap<>();
      for (int i = 0; i < executors.size(); i++)
        if (clausesByBucket.get(i).contains(clause.getKey()))
          for (final FuzzyExpansion expansion : executors.get(i).fuzzyExpansions(clause.getKey(), max))
            // the postings are not kept: only the terms are asked for
            union.putIfAbsent(expansion.key(), new FuzzyExpansion(expansion.key(), expansion.token(), expansion.boost(), null));
      final List<FuzzyExpansion> ranked = new ArrayList<>(union.values());
      ranked.sort(BEST_EXPANSION_FIRST);
      final int chosen = Math.min(ranked.size(), max);
      final Set<String> keys = HashSet.newHashSet(chosen);
      for (int i = 0; i < chosen; i++)
        keys.add(ranked.get(i).key());
      choices.put(clause.getKey(), new FuzzyChoice(keys, max, chosen == max && chosen > 0 ? ranked.get(chosen - 1) : null));
    }
    return choices;
  }

  /**
   * The query as {@link #collectMatches} decides it, for one record at a time (issue #16074).
   *
   * @param fuzzyChoices answers the terms the fuzzy clauses of the query expand to (see {@link #chooseFuzzyTerms}), asked only once
   *                     a record holds a term within the edits of one of them
   */
  RecordCheck recordCheck(final String queryString, final Supplier<Map<FuzzyQuery, FuzzyChoice>> fuzzyChoices) {
    resetState();
    return recordCheck(parseQuery(queryString), fuzzyChoices);
  }

  private RecordCheck recordCheck(final Query query, final Supplier<Map<FuzzyQuery, FuzzyChoice>> fuzzyChoices) {
    if (query instanceof final BooleanQuery bq) {
      final List<RecordCheck> exclusions = new ArrayList<>();
      final List<RecordCheck> musts = new ArrayList<>();
      final List<RecordCheck> shoulds = new ArrayList<>();
      for (final BooleanClause clause : bq.clauses()) {
        // collectMatches ignores a FILTER clause
        if (clause.occur() == BooleanClause.Occur.FILTER)
          continue;
        final RecordCheck check = recordCheck(clause.query(), fuzzyChoices);
        switch (clause.occur()) {
          case MUST_NOT -> exclusions.add(check);
          case MUST -> musts.add(check);
          default -> shoulds.add(check);
        }
      }
      if (musts.isEmpty() && shoulds.isEmpty() && exclusions.isEmpty())
        return record -> NO;
      // as collectMatches decides a group: its MUST clauses, or else one of its SHOULD clauses, or else every indexed record, and
      // none of its MUST_NOT clauses. A clause the record does not decide leaves the group undecided unless another clause settles it
      return record -> {
        byte answer;
        if (!musts.isEmpty()) {
          answer = YES;
          for (final RecordCheck must : musts) {
            final byte decided = must.decide(record);
            if (decided == NO)
              return NO;
            if (decided == UNDECIDED)
              answer = UNDECIDED;
          }
        } else if (!shoulds.isEmpty()) {
          answer = NO;
          for (int i = 0; i < shoulds.size() && answer != YES; i++) {
            final byte decided = shoulds.get(i).decide(record);
            if (decided != NO)
              answer = decided;
          }
          if (answer == NO)
            return NO;
        } else
          // every record the index holds: one without a posting (a value that analyzes to no token) is not told by its postings
          answer = record.keys.isEmpty() ? UNDECIDED : YES;
        for (final RecordCheck exclusion : exclusions) {
          final byte decided = exclusion.decide(record);
          if (decided == YES)
            return NO;
          if (decided == UNDECIDED)
            answer = UNDECIDED;
        }
        return answer;
      };
    }
    if (query instanceof final BoostQuery bq)
      return recordCheck(bq.getQuery(), fuzzyChoices);
    if (query instanceof final TermQuery tq) {
      final String key = storedKey(tq.getTerm().field(), tq.getTerm().text());
      return record -> record.keys.contains(key) ? YES : NO;
    }
    if (query instanceof final PhraseQuery pq)
      return phraseCheck(pq);
    if (query instanceof final PrefixQuery pq) {
      final String field = pq.getPrefix().field();
      final String prefix = normalizeText(field, pq.getPrefix().text());
      return prefix.isEmpty() ? record -> NO : tokenCheck(field, prefix, token -> true);
    }
    if (query instanceof final WildcardClause wc) {
      final String field = wc.getTerm().field();
      final String pattern = normalizeText(field, wc.getTerm().text());
      return pattern.isEmpty() ? record -> NO : regexCheck(field, extractLiteralPrefix(pattern), wildcardToRegex(pattern));
    }
    if (query instanceof final RegexpClause rc) {
      final String field = rc.getTerm().field();
      final String asWritten = rc.getTerm().text();
      final String regexText = FullTextQueryParsers.foldRegexpLiterals(asWritten, literal -> normalizeText(field, literal));
      return regexText.isEmpty() ? record -> NO : regexCheck(field, "", FullTextQueryParsers.compileRegexp(regexText, asWritten));
    }
    if (query instanceof final FuzzyQuery fq)
      return fuzzyCheck(fq, fuzzyChoices);
    // collectMatches answers nothing for any other clause; a record is not dropped for a clause this check does not know
    return record -> UNDECIDED;
  }

  /** The key {@link LSMTreeFullTextIndex#getPostings a term} is looked up under, as the index stores it: a property with COLLATE CI folds its case. */
  private String storedKey(final String field, final String text) {
    return String.valueOf(index.storedPosting(buildSearchKey(field, text)));
  }

  /** {@link #collectPhraseMatches} for one record: every term among its keys, then at the positions of the phrase in a value. */
  private RecordCheck phraseCheck(final PhraseQuery query) {
    final Term[] terms = query.getTerms();
    if (terms.length == 0)
      return record -> NO;
    final String[] phraseKeys = new String[terms.length];
    for (int i = 0; i < terms.length; i++)
      phraseKeys[i] = storedKey(terms[i].field(), terms[i].text());

    final String field = terms[0].field();
    final int property = isUnqualified(field) ? -1 : propertyNames.indexOf(storedField(field));
    // one term has no position to hold, and a qualifier naming no indexed property is left to its keys, as keepPhraseMatches does
    final boolean keysOnly = terms.length == 1 || property < 0 && !isUnqualified(field);
    final PhrasePositions phrase = keysOnly ? null : new PhrasePositions(query);
    final Analyzer valueAnalyzer = keysOnly ? null : phraseAnalyzer(property);
    return record -> {
      for (final String key : phraseKeys)
        if (!record.keys.contains(key))
          return NO;
      if (keysOnly)
        return YES;
      for (final Object[] values : record.values)
        if (holdsPhrase(phrase, property, valueAnalyzer, values))
          return YES;
      return NO;
    };
  }

  /**
   * The one walk of the prefix, wildcard and regexp clauses, for one record: whether one of its keys is a token of the clause's field
   * that starts with {@code prefix} and passes {@code matcher}, read as {@link #matchTokens} reads the keys of the index.
   */
  private RecordCheck tokenCheck(final String field, final String prefix, final Predicate<String> matcher) {
    final String fieldPrefix = fieldPrefix(field);
    if (!fieldPrefix.isEmpty()) {
      final String searchPrefix = fieldPrefix + prefix;
      return record -> {
        for (final String key : record.keys)
          if (key.startsWith(searchPrefix) && matcher.test(key.substring(fieldPrefix.length())))
            return YES;
        return NO;
      };
    }
    return record -> {
      for (final String key : record.keys) {
        final String token = FullTextKeys.unqualifiedToken(propertyNames, key);
        if (token != null && token.startsWith(prefix) && matcher.test(token))
          return YES;
      }
      return NO;
    };
  }

  /**
   * {@link #tokenCheck} with a pattern the statement wrote, each record under a deadline of its own as long as the one the search had
   * for the whole index. A pattern that runs past it is not tried on the records that follow: they are left undecided, so what the
   * check may cost in all is one deadline more than the tokens it decided.
   */
  private RecordCheck regexCheck(final String field, final String prefix, final Pattern regex) {
    final long timeout = GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(index.getDatabase());
    final long[] deadline = new long[1];
    final boolean[] gaveUp = new boolean[1];
    final RecordCheck check = tokenCheck(field, prefix, token -> TimeBoundRegex.matchesUntil(regex, token, deadline[0]));
    return record -> {
      if (gaveUp[0])
        return UNDECIDED;
      deadline[0] = TimeBoundRegex.newDeadline(timeout);
      try {
        return check.decide(record);
      } catch (final TimeoutException e) {
        gaveUp[0] = true;
        return UNDECIDED;
      }
    };
  }

  /**
   * {@link #collectFuzzyMatches} for one record: one of its keys is a term within the edits of the clause, read as
   * {@link #fuzzyExpansions} reads the keys of the index, and among the terms the clause expands to (see {@link FuzzyChoice#holds}).
   */
  private RecordCheck fuzzyCheck(final FuzzyQuery query, final Supplier<Map<FuzzyQuery, FuzzyChoice>> fuzzyChoices) {
    final String term = normalizeText(query.getTerm().field(), query.getTerm().text());
    if (term.isEmpty())
      return record -> NO;

    final String requiredPrefix = term.substring(0, Math.min(query.getPrefixLength(), term.length()));
    final String fieldPrefix = fieldPrefix(query.getTerm().field());
    final String searchPrefix = fieldPrefix + requiredPrefix;
    final int[] termPoints = codePointsOf(term);
    final int maxEdits = query.getMaxEdits();
    final boolean transpositions = query.getTranspositions();
    return record -> {
      FuzzyChoice choice = null;
      for (final String key : record.keys) {
        final String token;
        if (!fieldPrefix.isEmpty())
          token = key.startsWith(searchPrefix) ? key.substring(fieldPrefix.length()) : null;
        else {
          final String unqualified = FullTextKeys.unqualifiedToken(propertyNames, key);
          token = unqualified != null && unqualified.startsWith(requiredPrefix) ? unqualified : null;
        }
        if (token == null)
          continue;
        final int distance = fuzzyDistance(token, termPoints, transpositions, maxEdits);
        if (distance > maxEdits)
          continue;
        if (choice == null) {
          choice = fuzzyChoices.get().get(query);
          if (choice == null)
            // no bucket searched parses the clause: nothing tells which terms it expands to
            return UNDECIDED;
        }
        if (choice.holds(key, token, fuzzyBoost(token, distance, termPoints.length)))
          return YES;
      }
      return NO;
    };
  }

  /**
   * The scoring tokens, each with its boost in the order the BM25 pass sums them, of a query {@link FullTextTopKSearch} can answer
   * from the postings alone, with the ones every match must hold; or null for any other query.
   * <ul>
   *   <li>a disjunction of terms (issue #12458): terms, caret boosts and OR groups of them, which is also what a restriction to some
   *   fields turns an unqualified term into. It matches exactly the documents holding one of its tokens and scores each with the
   *   tokens it holds; no token is required;</li>
   *   <li>terms ANDed with one such disjunction of at least two distinct tokens (issue #13102), as {@code (group_id:"a") AND
   *   (x y z)}, the shape that scopes a keyword search to a tenant. A document then matches when it holds every required token and
   *   one of the others, and scores the tokens it holds, as in the general path.</li>
   * </ul>
   * A prohibited, phrase, prefix, wildcard, fuzzy or regexp clause, or more tokens than {@link #MAX_EXPANDED_SCORING_TERMS} (beyond
   * which a token matches but does not score), keep the general path.
   */
  TermShape termShape(final String queryText) {
    resetState();
    final Query query = parseQuery(queryText);
    if (isTermDisjunction(query)) {
      collectTokensOnly(query);
      if (scoringTokens.isEmpty() || scoringTokens.size() >= MAX_EXPANDED_SCORING_TERMS)
        return null;
      return new TermShape(new LinkedHashMap<>(scoringTokens), Set.of());
    }
    if (!(query instanceof final BooleanQuery bq) || bq.getMinimumNumberShouldMatch() > 0 || bq.clauses().size() < 2)
      return null;
    final List<Query> requiredTerms = new ArrayList<>();
    Query disjunction = null;
    for (final BooleanClause clause : bq.clauses()) {
      if (clause.occur() != BooleanClause.Occur.MUST)
        return null;
      final Query inner = unwrapSingleClause(clause.query());
      if (isSingleTerm(inner))
        requiredTerms.add(inner);
      else if (disjunction == null && isTermDisjunction(inner))
        disjunction = inner;
      else
        return null;
    }
    if (disjunction == null || requiredTerms.isEmpty())
      return null;

    final Set<String> required = new HashSet<>();
    for (final Query term : requiredTerms) {
      resetState();
      collectTokensOnly(term);
      required.addAll(scoringTokens.keySet());
    }
    resetState();
    collectTokensOnly(disjunction);
    // a token both required and optional would be walked and probed at once: the general path answers it
    for (final String token : scoringTokens.keySet())
      if (required.contains(token))
        return null;
    // one distinct keyword, `(x x)` as much as `(x)`, makes a conjunction of terms, which the general path answers (each bucket's
    // best matches): `(x)` unwraps to a single term and is required, so `(x x)` must not take another path than it
    if (scoringTokens.size() < 2)
      return null;
    resetState();
    collectTokensOnly(query);
    if (required.isEmpty() || scoringTokens.size() >= MAX_EXPANDED_SCORING_TERMS)
      return null;
    return new TermShape(new LinkedHashMap<>(scoringTokens), required);
  }

  /** The scoring tokens of a query with their boosts, and those of them every match must hold. */
  record TermShape(LinkedHashMap<String, Float> tokens, Set<String> required) {
  }

  /** A group of one clause that is no negation is its clause: {@code (a)} parses to a group around {@code a}. */
  private static Query unwrapSingleClause(Query query) {
    while (query instanceof final BooleanQuery bq && bq.clauses().size() == 1 && bq.getMinimumNumberShouldMatch() == 0
        && bq.clauses().getFirst().occur() != BooleanClause.Occur.MUST_NOT)
      query = bq.clauses().getFirst().query();
    return query;
  }

  private static boolean isSingleTerm(final Query query) {
    return query instanceof TermQuery || query instanceof final BoostQuery bq && bq.getQuery() instanceof TermQuery;
  }

  private static boolean isTermDisjunction(final Query query) {
    if (query instanceof TermQuery)
      return true;
    if (query instanceof final BoostQuery bq)
      return isTermDisjunction(bq.getQuery());
    if (query instanceof final BooleanQuery bq) {
      if (bq.clauses().isEmpty() || bq.getMinimumNumberShouldMatch() > 0)
        return false;
      for (final BooleanClause clause : bq.clauses())
        if (clause.occur() != BooleanClause.Occur.SHOULD || !isTermDisjunction(clause.query()))
          return false;
      return true;
    }
    return false;
  }

  /**
   * Returns the bucket-local candidate set without applying bucket-local BM25 statistics. Used by type-wide search so matching
   * remains bucket-local while scoring uses one comparable corpus scope across every bucket.
   */
  BM25QueryMatch collectBM25Matches(final String queryString) {
    if (!index.isBM25())
      throw new IllegalStateException("BM25 matching requires a BM25 full-text index");

    guard.check();
    resetState();
    final Map<RID, AtomicInteger> matches = collectQueryMatches(parseQuery(queryString));
    // The tokens keep this executor's order rather than Map.copyOf's, which is salted per JVM: it is the order every bucket sums
    // a document's contributions in, so a score does not move in its last bit from one run to the next (issue #12458)
    return new BM25QueryMatch(Set.copyOf(matches.keySet()), Collections.unmodifiableMap(new LinkedHashMap<>(scoringTokens)),
        Map.copyOf(documentFrequencies));
  }

  private Query parseQuery(final String queryString) {
    // Every walk of a query starts here, so the size of a query is checked here, once
    FullTextQueryParsers.checkText(queryString);
    try {
      // QueryParser is not thread-safe, so create one per invocation.
      final Query query = createQueryParser().parse(queryString);
      FullTextQueryParsers.checkTree(query);
      return query;
    } catch (final ParseException e) {
      throw new FullTextQueryParseException("Invalid search query: " + queryString, e);
    }
  }

  private IndexCursor executeQuery(final Query query, int limit) {
    final Map<RID, AtomicInteger> scoreMap = collectQueryMatches(query);
    if (ridFilter != null) {
      // Before the scoring and the limit: the best matches are the best of those the filter keeps. The scores do not change,
      // the document frequencies were counted on the postings
      final int bucketId = index.getAssociatedBucketId();
      // A predicate on the records is decided through an index listing no longer than the matches (issue #11069)
      ridFilter.listBucket(bucketId, scoreMap.size());
      scoreMap.keySet().removeIf(rid -> !ridFilter.accepts(rid));
      if (!ridFilter.decidesBucket(bucketId))
        // the predicate is left to the records once loaded: the best matches kept here could all fail it
        limit = -1;
    }

    // BM25 path: collectMatches above determined WHICH documents match (boolean/phrase/wildcard semantics). Re-rank that
    // candidate set with BM25 using the scoring tokens captured during matching.
    // The result entries carry EMPTY keys (here and in the CLASSIC branch below): a SEARCH_INDEX query is a multi-token Lucene
    // query, not a single index key, so there is no meaningful single key tuple to attach (unlike the direct index.get() path,
    // whose single query keys flow through). The SQL SEARCH_INDEX function reads only RID + $score from these entries, never
    // getKeys(); a direct executor.search() caller should likewise not rely on getKeys() for this path.
    if (index.isBM25())
      return index.scoreCandidatesBM25(scoreMap.keySet(), scoringTokens, new Object[] {}, limit, guard);

    final ArrayList<IndexCursorEntry> list = new ArrayList<>(scoreMap.size());

    for (final Map.Entry<RID, AtomicInteger> entry : scoreMap.entrySet()) {
      tick();
      list.add(new IndexCursorEntry(new Object[] {}, entry.getKey(), entry.getValue().get()));
    }

    // Sort by score descending, then by RID for deterministic ordering
    list.sort((o1, o2) -> {
      final int scoreCompare = Integer.compare(o2.score, o1.score);
      if (scoreCompare != 0)
        return scoreCompare;
      return o1.record.getIdentity().compareTo(o2.record.getIdentity());
    });

    if (limit > 0 && list.size() > limit) {
      return new TempIndexCursor(list.subList(0, limit));
    }
    return new TempIndexCursor(list);
  }

  private Map<RID, AtomicInteger> collectQueryMatches(final Query query) {
    final Map<RID, AtomicInteger> scoreMap = new HashMap<>();
    collectMatches(query, scoreMap);
    return scoreMap;
  }

  private void collectMatches(final Query query, final Map<RID, AtomicInteger> scoreMap) {

    if (query instanceof final BooleanQuery bq) {
      if (tokensOnly) {
        // Only the positive clauses contribute scoring tokens; recurse to capture them and skip all set intersection/merge work.
        for (final BooleanClause clause : bq.clauses())
          if (clause.occur() != BooleanClause.Occur.MUST_NOT)
            collectMatches(clause.query(), scoreMap);
        return;
      }

      // A group answers what Lucene's BooleanQuery answers (issue #12474): the records matching all its MUST clauses, or, without
      // one, any of its SHOULD clauses, less the records matching any of its MUST_NOT clauses. Which of these applies is decided
      // by the clauses the group HAS, never by what they matched: a bucket holding no match of the SHOULD clauses answers nothing,
      // not the complement of the MUST_NOT clauses. A MUST_NOT clause excludes from its own group only, so `(foo -bar) baz`
      // answers a record holding `bar baz`.
      Map<RID, AtomicInteger> mustResults = null;
      final Map<RID, AtomicInteger> shouldResults = new HashMap<>();
      boolean hasShouldClauses = false;
      boolean hasMustNotClauses = false;

      for (final BooleanClause clause : bq.clauses()) {
        switch (clause.occur()) {
          case MUST -> {
            final Map<RID, AtomicInteger> termResults = new HashMap<>();
            collectMatches(clause.query(), termResults);

            if (mustResults == null) {
              mustResults = termResults;
            } else {
              // Intersection: keep only RIDs that appear in both
              mustResults.keySet().retainAll(termResults.keySet());
              // Add scores
              for (final Map.Entry<RID, AtomicInteger> entry : mustResults.entrySet()) {
                tick();
                entry.getValue().addAndGet(termResults.get(entry.getKey()).get());
              }
            }
          }
          case SHOULD -> {
            hasShouldClauses = true;
            collectMatches(clause.query(), shouldResults);
          }
          case MUST_NOT -> hasMustNotClauses = true;
          // no parser of ours writes a FILTER clause
          case FILTER -> {
          }
        }
      }

      final Map<RID, AtomicInteger> groupResults;
      boolean exclusionsApplied = false;
      boolean writtenInPlace = false;
      if (mustResults != null) {
        // SHOULD clauses add bonus score to documents that already match every MUST clause
        if (!shouldResults.isEmpty())
          for (final Map.Entry<RID, AtomicInteger> entry : mustResults.entrySet()) {
            tick();
            final AtomicInteger bonus = shouldResults.get(entry.getKey());
            if (bonus != null)
              entry.getValue().addAndGet(bonus.get());
          }
        groupResults = mustResults;
      } else if (hasShouldClauses)
        // No MUST clauses: SHOULD results are returned (standard OR behavior), even when they are none
        groupResults = shouldResults;
      else if (hasMustNotClauses) {
        // A group made only of MUST_NOT clauses answers every indexed record less what they match, where Lucene answers nothing:
        // an ArcadeDB extension, so that `-bar` is a query, and `+foo +(-bar)` is foo less bar. What they match is collected first
        // and the index is read once after it, keeping the records that are not among them
        final Map<RID, AtomicInteger> prohibited = new HashMap<>();
        collectProhibitedClauses(bq, prohibited);
        // an answer that is the whole of this call's result is written in place, not built and then copied into it
        writtenInPlace = scoreMap.isEmpty();
        groupResults = writtenInPlace ? scoreMap : new HashMap<>();
        collectIndexedRidsExcept(prohibited, groupResults);
        exclusionsApplied = true;
      } else
        return;

      // The MUST_NOT clauses are matched only when there is something left for them to exclude
      if (hasMustNotClauses && !exclusionsApplied)
        for (final BooleanClause clause : bq.clauses()) {
          if (groupResults.isEmpty())
            break;
          if (clause.occur() == BooleanClause.Occur.MUST_NOT)
            removeMatches(clause.query(), groupResults);
        }

      if (!writtenInPlace) {
        if (scoreMap.isEmpty())
          scoreMap.putAll(groupResults);
        else
          for (final Map.Entry<RID, AtomicInteger> entry : groupResults.entrySet()) {
            tick();
            scoreMap.computeIfAbsent(entry.getKey(), k -> new AtomicInteger(0)).addAndGet(entry.getValue().get());
          }
      }

    } else if (query instanceof BoostQuery bq) {
      // Caret boost, e.g. `title:java^3`. Compound nested boosts and descend into the wrapped query.
      final float saved = currentBoost;
      currentBoost *= bq.getBoost();
      try {
        collectMatches(bq.getQuery(), scoreMap);
      } finally {
        currentBoost = saved;
      }
    } else if (query instanceof final TermQuery tq) {
      collectTermMatches(tq, scoreMap);
    } else if (query instanceof final PhraseQuery pq) {
      collectPhraseMatches(pq, scoreMap);
    } else if (query instanceof final PrefixQuery pq) {
      collectPrefixMatches(pq, scoreMap);
    } else if (query instanceof final WildcardClause wc) {
      collectWildcardMatches(wc, scoreMap);
    } else if (query instanceof final FuzzyQuery fq) {
      collectFuzzyMatches(fq, scoreMap);
    } else if (query instanceof final RegexpClause rc) {
      collectRegexpMatches(rc, scoreMap);
    }
    // A range and the match-all clause never get here: FullTextQueryParsers.checkTree refuses them when the query is parsed, as they
    // cannot be answered and a clause that is dropped changes the answer (issue #14147). Other Lucene query types are ignored.
  }

  /**
   * Removes from {@code results} the records a MUST_NOT clause matches. The clause is matched as any other query, so a group nested
   * in it is decided with its own MUST_NOT clauses: {@code java -(database -tutorial)} keeps a record holding all three words. Its
   * tokens are negative and must not contribute to BM25 scoring, so token capture is suppressed for the duration of the scan.
   */
  private void removeMatches(final Query query, final Map<RID, AtomicInteger> results) {
    final Map<RID, AtomicInteger> prohibited = new HashMap<>();
    collectExclusion(query, prohibited);
    for (final RID rid : prohibited.keySet()) {
      tick();
      results.remove(rid);
    }
  }

  /**
   * Adds to {@code prohibited} the records the MUST_NOT clauses of {@code group} match, each matched as {@link #removeMatches}
   * matches one. A clause that is a group of its own is matched before the others, so that what the others matched is not held
   * while it is. Their tokens are negative, so no order of them changes what BM25 scoring sees.
   */
  private void collectProhibitedClauses(final BooleanQuery group, final Map<RID, AtomicInteger> prohibited) {
    for (final BooleanClause clause : group.clauses())
      if (clause.occur() == BooleanClause.Occur.MUST_NOT && isGroup(clause.query()))
        collectExclusion(clause.query(), prohibited);
    for (final BooleanClause clause : group.clauses())
      if (clause.occur() == BooleanClause.Occur.MUST_NOT && !isGroup(clause.query()))
        collectExclusion(clause.query(), prohibited);
  }

  /** Adds to {@code prohibited} the records {@code query} matches, as a MUST_NOT clause does: its tokens are negative. */
  private void collectExclusion(final Query query, final Map<RID, AtomicInteger> prohibited) {
    final boolean previous = collectingExclusion;
    collectingExclusion = true;
    try {
      collectMatches(query, prohibited);
    } finally {
      collectingExclusion = previous;
    }
  }

  private static boolean isGroup(final Query query) {
    return query instanceof BooleanQuery || query instanceof final BoostQuery bq && isGroup(bq.getQuery());
  }

  /**
   * Records a positive scoring token (in its stored-key form) and its field boost for the later BM25 re-ranking pass. No-op when
   * the index is not BM25 or while collecting MUST_NOT exclusion terms. When a token is seen more than once the highest boost
   * wins.
   */
  private void recordScoringToken(final String storedKey, final float boost) {
    if (collectingExclusion || !index.isBM25())
      return;
    // Single get(): the cap drops only genuinely new tokens once the limit is reached (a pathological wildcard/fuzzy expansion
    // would otherwise add one posting-list scan per matched term to the re-rank pass); an already-seen token may still raise its
    // boost without growing the map. Matching is unaffected, so the result set stays correct - excess terms just stop scoring.
    final Float current = scoringTokens.get(storedKey);
    if (current == null && scoringTokens.size() >= MAX_EXPANDED_SCORING_TERMS) {
      maybeWarnExpansionCap();
      return;
    }
    // Combine the per-field boost with the caret boost in effect for this part of the query; keep the highest seen.
    final float combined = boost * currentBoost;
    if (current == null || combined > current)
      scoringTokens.put(storedKey, combined);
  }

  /**
   * Records how many live documents in this bucket contain {@code storedKey}. A single query can walk the same token more than
   * once (a repeated term, or overlapping wildcard ranges such as {@code ap*} and {@code app*}); every such walk counts the whole
   * posting list, so the merge keeps the maximum rather than summing and double-counting.
   */
  private void recordDocumentFrequency(final String storedKey, final long frequency) {
    if (collectingExclusion || !index.isBM25() || frequency < 1)
      return;
    documentFrequencies.merge(storedKey, frequency, Math::max);
  }

  /**
   * Logs the scoring-token-cap WARNING at most once per {@link #EXPANSION_WARN_THROTTLE_MS} across the JVM (a new executor per
   * query means a per-query flag would not suppress it for a repeated huge wildcard). The CAS ensures a single winner per window.
   */
  private void maybeWarnExpansionCap() {
    final long now = System.currentTimeMillis();
    final long last = lastExpansionWarnMs.get();
    if (now - last >= EXPANSION_WARN_THROTTLE_MS && lastExpansionWarnMs.compareAndSet(last, now))
      LogManager.instance().log(this, Level.WARNING,
          "Full-text query expanded to more than %d scoring terms on index '%s'; additional terms are matched but not BM25-scored. "
              + "Consider a more specific query (narrower wildcard/fuzzy). (throttled, logged at most once per %d s)",
          MAX_EXPANDED_SCORING_TERMS, index.getName(), EXPANSION_WARN_THROTTLE_MS / 1000);
  }

  /**
   * Logs the pure-negative full-index-scan WARNING, throttled like {@link #maybeWarnExpansionCap()}.
   */
  private void maybeWarnPureNegativeScan(final int universeSize) {
    final long now = System.currentTimeMillis();
    final long last = lastPureNegativeWarnMs.get();
    if (now - last >= EXPANSION_WARN_THROTTLE_MS && lastPureNegativeWarnMs.compareAndSet(last, now))
      LogManager.instance().log(this, Level.WARNING,
          "Pure-negative full-text query on index '%s' materialized %d documents (the whole index) to compute the complement. "
              + "Add a positive clause to bound the scan. (throttled, logged at most once per %d s)",
          index.getName(), universeSize, EXPANSION_WARN_THROTTLE_MS / 1000);
  }

  /**
   * Returns true when a parsed query field denotes the "unqualified" target rather than a real, field-qualified clause. See
   * {@link #isUnqualified(List, String)}, which owns the rule for both query paths.
   */
  private boolean isUnqualified(final String field) {
    return isUnqualified(propertyNames, field);
  }

  /**
   * The one place the "is this qualifier really a field?" rule lives, consulted by both full-text query paths: this
   * Lucene-backed executor and the direct {@code get()} lookup in {@link LSMTreeFullTextIndex#parseQueryTerms}.
   * <p>
   * A term is unqualified when the parser left it on the {@link #DEFAULT_FIELD} sentinel, or when it is qualified with the
   * sole property of a single-property index: such an index stores only unprefixed postings (see
   * {@link LSMTreeFullTextIndex#put}), so {@code field:term} and {@code term} are equivalent there. This is what lets a
   * non-colliding sentinel be used without breaking single-property {@code content:term} queries. The property is compared
   * by its BASE name, since {@code obj.hd} is what a query can write for a property the index calls {@code obj.hd by item}.
   * <p>
   * Issue #6382 existed because the two paths had encoded this rule separately and drifted: the executor had it and the
   * direct path did not, so a single-property index answered nothing for any literal containing a colon. Both now call
   * here, so there is nothing left to drift (issue #6414, item 4).
   *
   * @param propertyNames the indexed property names, in index order
   * @param field         the field a parsed query term is qualified with, or null/empty for none
   */
  static boolean isUnqualified(final List<String> propertyNames, final String field) {
    if (field == null || field.isEmpty() || DEFAULT_FIELD.equals(field))
      return true;
    return propertyNames != null && propertyNames.size() == 1 && Index.basePropertyName(propertyNames.getFirst())
        .equals(field);
  }

  /**
   * Returns the BM25 field boost for a query field: the configured per-field boost for an explicit field, or 1.0 for an
   * unqualified term.
   */
  private float boostFor(final String field) {
    if (!isUnqualified(field) && metadata != null)
      // A per-field boost is declared under the property name the index carries ({@code keywords by item_boost}), the
      // same spelling the direct get() path looks up: the qualifier has to be resolved here too or a BY ITEM property's
      // boost is silently dropped by SEARCH_INDEX while CONTAINSTEXT applies it (issue #7000 review follow-up)
      return metadata.getFieldBoost(storedField(field));
    return 1.0f;
  }

  /**
   * Seeds the score map with every record reachable through the underlying index but those in {@code excluded}. Used as the
   * candidate universe for a group made only of MUST_NOT clauses, whose matches {@code excluded} holds, so that the complement is
   * built in one pass over the index. Runs in O(index entries) where one entry exists per (token, RID) pair, not per unique
   * document, so a document indexed under N tokens is visited N times and deduplicated via computeIfAbsent. Each RID is assigned a
   * constant score of 1 because no positive clause contributed to its presence in the result set.
   */
  private void collectIndexedRidsExcept(final Map<RID, AtomicInteger> excluded, final Map<RID, AtomicInteger> scoreMap) {
    final IndexCursor cursor = index.iterateUnderlying(true, null, true);
    try {
      while (cursor.hasNext()) {
        tick();
        final RID rid = cursor.next().getIdentity();
        if (!excluded.containsKey(rid))
          scoreMap.computeIfAbsent(rid, k -> new AtomicInteger(1));
      }
    } finally {
      // a compacted-series cursor registers with its file, so an abandoned one keeps a retired file alive for the
      // lifetime of the database
      cursor.close();
    }
    // A pure-negative query (only MUST_NOT clauses) has no candidate set, so the whole index must be materialized to subtract the
    // excluded RIDs and form the complement. This is O(index) in time and memory; warn (throttled) when the materialized universe
    // is large so an operator who wrote e.g. `-the` notices the cost and adds a positive clause to bound it.
    if (scoreMap.size() >= PURE_NEGATIVE_WARN_THRESHOLD)
      maybeWarnPureNegativeScan(scoreMap.size());
  }

  private void collectTermMatches(final TermQuery query, final Map<RID, AtomicInteger> scoreMap) {
    final String field = query.getTerm().field();
    final String text = query.getTerm().text();

    // For field-specific queries (e.g., "title:java"), prepend the stored field name (see buildSearchKey)
    final String searchKey = buildSearchKey(field, text);

    recordScoringToken(searchKey, boostFor(field));
    if (tokensOnly)
      return;

    // Raw postings lookup: we only need the matching RIDs here. The BM25 score is computed once, later, by scoreCandidatesBM25;
    // going through index.get() would run (and then discard) the full scoring pipeline for every term.
    // The postings are read as primitive arrays (issue #13100): a cursor over them builds a result map and a set of the
    // RIDs it has seen, and both grow as the postings are read - a term that matches a third of the corpus (the tenant of a
    // scoped search) made the query build and rehash two maps of 33,000 entries, and an object per posting.
    final LSMTreeIndexPostings postings = index.readPostings(searchKey);
    final int[] postingBuckets = postings.bucketIds();
    final long[] postingPositions = postings.positions();
    final int postingCount = postings.size();
    long df = 0L;
    // The identities are bound to the database the index belongs to, as the cursor over the postings gave them: a result that reaches the
    // caller loads its record from that database, not from whichever one is active on the calling thread
    final DatabaseInternal database = index.getDatabase();
    for (int i = 0; i < postingCount; ++i) {
      tick();
      // Deletion markers carry a negative bucket id: they are not live documents and must not inflate the document frequency.
      if (postingBuckets[i] < 0)
        continue;
      ++df;
      scoreMap.computeIfAbsent(database.newRID(postingBuckets[i], postingPositions[i]), k -> new AtomicInteger(0)).incrementAndGet();
    }
    recordDocumentFrequency(searchKey, df);
  }

  private void collectPhraseMatches(final PhraseQuery query, final Map<RID, AtomicInteger> scoreMap) {
    // For phrase queries, all terms must match in the same document, and then at the positions the phrase gives them
    // (keepPhraseMatches). Every phrase term is looked up under the SAME key a single-term query would use (buildSearchKey), so
    // a phrase qualified to a field stays within that field and takes that field's boost; looking the terms up by their bare
    // text matched the phrase across every indexed property while the single-term form of the same query was correctly
    // restricted (issue #7000).
    final Term[] terms = query.getTerms();
    if (terms.length == 0)
      return;

    if (tokensOnly) {
      for (final Term term : terms)
        recordScoringToken(buildSearchKey(term.field(), term.text()), boostFor(term.field()));
      return;
    }

    Map<RID, AtomicInteger> intersection = null;

    for (final Term term : terms) {
      final String searchKey = buildSearchKey(term.field(), term.text());
      recordScoringToken(searchKey, boostFor(term.field()));
      final Map<RID, AtomicInteger> termMatches = new HashMap<>();
      long df = 0L;
      try (final IndexCursor cursor = index.getPostings(searchKey)) {
        while (cursor.hasNext()) {
          tick();
          final RID rid = cursor.next().getIdentity();
          // Deletion markers carry a negative bucket id and must not inflate the document frequency.
          if (rid.getBucketId() >= 0)
            ++df;
          termMatches.put(rid, new AtomicInteger(1));
        }
      }
      recordDocumentFrequency(searchKey, df);

      if (intersection == null) {
        intersection = termMatches;
      } else {
        intersection.keySet().retainAll(termMatches.keySet());
      }
    }

    if (terms.length > 1)
      keepPhraseMatches(query, intersection.keySet());

    for (final RID rid : intersection.keySet()) {
      tick();
      scoreMap.computeIfAbsent(rid, k -> new AtomicInteger(0)).addAndGet(terms.length);
    }
  }

  /**
   * Keeps the records of {@code candidates} that hold the phrase: its terms at the positions the query gives them, moved by no more
   * than its slop in all, as Lucene's PhraseQuery matches them (issue #12165). The postings keep no position, so each candidate's
   * indexed values are analyzed again with the analyzer that wrote them: the property's own for a qualified phrase on a property that
   * has one (issue #12163), the index analyzer otherwise. A qualified phrase is looked for in its property, an unqualified one in
   * each property of the index on its own: a phrase does not span two properties. The values of a list are one sequence of
   * positions, the analyzer's position increment gap apart, as Lucene indexes a multi-valued field.
   */
  private void keepPhraseMatches(final PhraseQuery query, final Set<RID> candidates) {
    final String field = query.getTerms()[0].field();
    final int property = isUnqualified(field) ? -1 : propertyNames.indexOf(storedField(field));
    if (property < 0 && !isUnqualified(field))
      // a qualifier naming no indexed property: its keys are literal tokens, which the values do not hold as such
      return;

    final PhrasePositions phrase = new PhrasePositions(query);
    final Analyzer valueAnalyzer = phraseAnalyzer(property);
    final DatabaseInternal database = index.getDatabase();
    candidates.removeIf(rid -> {
      tick();
      if (rid.getBucketId() < 0)
        return false;
      final Record record;
      try {
        record = database.lookupByRID(rid, true);
      } catch (final RecordNotFoundException e) {
        return true;
      }
      if (!(record instanceof final Document document))
        return true;
      final boolean[] found = new boolean[1];
      database.getIndexer().forEachIndexKey(index, document, keys -> {
        if (!found[0])
          found[0] = holdsPhrase(phrase, property, valueAnalyzer, keys);
      });
      return !found[0];
    });
  }

  /**
   * The analyzer the values a phrase is looked for in were indexed with: the property's own for a phrase qualified to a property
   * that has one (issue #12163), the index analyzer otherwise.
   *
   * @param property the position of the property the phrase is qualified to, or -1 for an unqualified phrase
   */
  private Analyzer phraseAnalyzer(final int property) {
    final Analyzer propertyAnalyzer = property >= 0 ? index.getPropertyAnalyzer(propertyNames.get(property)) : null;
    return propertyAnalyzer != null ? propertyAnalyzer : index.getIndexAnalyzer();
  }

  /** Whether one of the indexed values of a record holds the phrase: the value of {@code property}, or any of them for -1. */
  private boolean holdsPhrase(final PhrasePositions phrase, final int property, final Analyzer valueAnalyzer, final Object[] values) {
    for (int i = 0; i < values.length; i++)
      if ((property < 0 || property == i) && values[i] != null && phrase.matches(
          LSMTreeFullTextIndex.tokenPositions(valueAnalyzer, values[i], phrase.terms()), this::tick))
        return true;
    return false;
  }

  /**
   * The terms of a phrase, their positions in the query and its slop. A record holds the phrase when each term can be given one of
   * its positions in the value, a term repeated in the phrase a different one each time, so that the positions less the query
   * positions spread over no more than the slop: Lucene's match length, 0 for an exact phrase.
   */
  private static final class PhrasePositions {
    private final String[]    terms;
    private final int[]       offsets;
    private final int         slop;
    private final Set<String> distinct;
    // per term, the index of the previous term of the phrase that is the same token, or -1
    private final int[]       previousSame;

    private PhrasePositions(final PhraseQuery query) {
      final Term[] queryTerms = query.getTerms();
      this.terms = new String[queryTerms.length];
      for (int i = 0; i < queryTerms.length; i++)
        terms[i] = queryTerms[i].text();
      // in ascending order: PhraseQuery takes its positions in order
      this.offsets = query.getPositions();
      this.slop = query.getSlop();
      this.distinct = Set.copyOf(Arrays.asList(terms));
      this.previousSame = new int[terms.length];
      for (int i = 0; i < terms.length; i++) {
        previousSame[i] = -1;
        for (int j = i - 1; j >= 0 && previousSame[i] < 0; j--)
          if (terms[j].equals(terms[i]))
            previousSame[i] = j;
      }
    }

    private Set<String> terms() {
      return distinct;
    }

    /**
     * A placement has a smallest offset (a position less its query position), the offset of one occurrence of one term: each of
     * those is tried as the bottom of a window {@code slop} wide, which holds the phrase when every term has a free position in it.
     * That is a number of windows linear in the occurrences, each decided in one pass over the terms, where trying every placement
     * of a repeated term grew with the factorial of its occurrences (review of #12180).
     *
     * @param positions per term, its count in the first cell and its positions in ascending order after it
     * @param tick      called once per window, so a terminated or timed-out statement stops inside the check
     */
    private boolean matches(final Map<String, int[]> positions, final Runnable tick) {
      final int[][] lists = new int[terms.length][];
      for (int i = 0; i < terms.length; i++) {
        lists[i] = positions.get(terms[i]);
        if (lists[i] == null)
          return false;
      }
      final int[] taken = new int[terms.length];
      for (int i = 0; i < terms.length; i++)
        for (int k = 1; k <= lists[i][0]; k++) {
          tick.run();
          if (fits(lists[i][k] - offsets[i], lists, taken))
            return true;
        }
      return false;
    }

    /**
     * Whether every term has a position whose offset lies between {@code low} and {@code low + slop}, a term repeated in the phrase a
     * later position each time. The terms are taken in query order, each given the first position of its range after the one the
     * same term took last. That loses no placement: the ranges of the occurrences of one term are equally wide and come in query
     * order, so the earliest position never takes one a later occurrence needed, and two occurrences of a term placed the other way
     * round spread no wider once swapped (each offset they would get lies between the two they had).
     */
    private boolean fits(final int low, final int[][] lists, final int[] taken) {
      for (int i = 0; i < terms.length; i++) {
        int from = low + offsets[i];
        if (previousSame[i] >= 0)
          from = Math.max(from, taken[previousSame[i]] + 1);
        final int[] list = lists[i];
        final int k = firstAtLeast(list, list[0], from);
        if (k > list[0] || list[k] > low + offsets[i] + slop)
          return false;
        taken[i] = list[k];
      }
      return true;
    }

    private static int firstAtLeast(final int[] list, final int count, final int value) {
      int low = 1;
      int high = count + 1;
      while (low < high) {
        final int mid = (low + high) >>> 1;
        if (list[mid] < value)
          low = mid + 1;
        else
          high = mid;
      }
      return low;
    }
  }

  private void collectPrefixMatches(final PrefixQuery query, final Map<RID, AtomicInteger> scoreMap) {
    final String field = query.getPrefix().field();
    final String prefix = normalizeText(field, query.getPrefix().text());
    if (prefix.isEmpty())
      return;

    matchTokens(field, prefix, token -> true, scoreMap);
  }

  private void collectWildcardMatches(final WildcardClause query, final Map<RID, AtomicInteger> scoreMap) {
    final String field = query.getTerm().field();
    final String pattern = normalizeText(field, query.getTerm().text());
    if (pattern.isEmpty())
      return;

    final Pattern regex = wildcardToRegex(pattern);
    // A sequence of several *'s (translated to .* by wildcardToRegex, same shape as %  in SQL LIKE) reproduces
    // catastrophic backtracking without needing grouping/alternation/nested quantifiers - issue #5886 follow-up.
    // One shared deadline for the whole scan, same rationale as collectRegexpMatches.
    final long deadline = TimeBoundRegex.newDeadline(GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(index.getDatabase()));

    // The literal prefix (everything up to the first wildcard char) bounds the walk; a leading wildcard walks every key
    matchTokens(field, extractLiteralPrefix(pattern), token -> TimeBoundRegex.matchesUntil(regex, token, deadline), scoreMap);
  }

  /**
   * Matches the terms a fuzzy clause expands to: at most {@link FullTextIndexMetadata#getFuzzyMaxExpansions()} of them, the best
   * ones as Lucene's FuzzyQuery ranks them (see {@link #BEST_EXPANSION_FIRST}), chosen across the buckets searched when the
   * coordinator chose them (see {@link #withFuzzyExpansions}) and in this bucket otherwise (issue #12462). The walk that chose them
   * kept their postings, which are matched from there instead of from a second walk of the index (issue #12477).
   */
  private void collectFuzzyMatches(final FuzzyQuery query, final Map<RID, AtomicInteger> scoreMap) {
    List<FuzzyExpansion> expansions = chosenFuzzyExpansions != null ? chosenFuzzyExpansions.get(query) : null;
    if (expansions == null)
      expansions = fuzzyExpansions(query, maxExpansions());
    if (expansions.isEmpty())
      return;

    // In the order a walk of the index meets them, which decides which terms still score once the query reaches
    // MAX_EXPANDED_SCORING_TERMS: the escaped keys (see FullTextKeys, issue #12162), then the plain ones, each in key order
    final List<FuzzyExpansion> ordered = new ArrayList<>(expansions);
    ordered.sort(INDEX_WALK_ORDER);

    final float boost = boostFor(query.getTerm().field());
    for (final FuzzyExpansion expansion : ordered) {
      recordScoringToken(expansion.key(), boost);
      long live = 0L;
      for (final RID rid : expansion.postings()) {
        tick();
        // Deletion markers carry a negative bucket id and must not inflate the document frequency
        if (rid.getBucketId() >= 0)
          ++live;
        if (!tokensOnly)
          scoreMap.computeIfAbsent(rid, k -> new AtomicInteger(0)).incrementAndGet();
      }
      recordDocumentFrequency(expansion.key(), live);
    }
  }

  private static boolean isEscapedKey(final String key) {
    return !key.isEmpty() && key.charAt(0) == FullTextKeys.ESCAPE;
  }

  /** The most terms a fuzzy clause expands to (issue #12462): Lucene's FuzzyQuery default unless the index sets its own. */
  private int maxExpansions() {
    return metadata != null ? metadata.getFuzzyMaxExpansions() : FuzzyQuery.defaultMaxExpansions;
  }

  /**
   * One indexed term a fuzzy clause matches: its stored key, the token the edit distance was measured on (the key without its field
   * prefix), the boost Lucene's FuzzyTermsEnum gives it, which is what ranks the expansions, and the postings of the bucket under
   * the key, kept by the walk that chose it so the matching does not read them again (issue #12477).
   */
  record FuzzyExpansion(String key, String token, float boost, RID[] postings) {
  }

  /**
   * The terms every fuzzy clause of a query expands to, chosen once across all the buckets a search walks (the buckets of one type,
   * or those of every type of a logical index), with the postings each bucket holds under them (issues #12462, #12477, #12478).
   */
  static final class FuzzySelection {
    /** Nothing chosen across buckets: each bucket chooses the expansions of its clauses itself. */
    static final FuzzySelection NONE = new FuzzySelection();

    private final Map<LSMTreeFullTextIndex, Map<FuzzyQuery, List<FuzzyExpansion>>> byBucket = new IdentityHashMap<>();

    private void put(final LSMTreeFullTextIndex bucket, final FuzzyQuery query, final List<FuzzyExpansion> expansions) {
      byBucket.computeIfAbsent(bucket, k -> new HashMap<>()).put(query, expansions);
    }

    /** Per fuzzy clause, the expansions of {@code bucket}, or null when nothing was chosen for it. */
    Map<FuzzyQuery, List<FuzzyExpansion>> of(final LSMTreeFullTextIndex bucket) {
      return byBucket.get(bucket);
    }

    /** Per fuzzy clause, the stored keys it expands to in any bucket. */
    Map<FuzzyQuery, Set<String>> keys() {
      final Map<FuzzyQuery, Set<String>> keys = new HashMap<>();
      for (final Map<FuzzyQuery, List<FuzzyExpansion>> bucket : byBucket.values())
        for (final Map.Entry<FuzzyQuery, List<FuzzyExpansion>> clause : bucket.entrySet()) {
          final Set<String> clauseKeys = keys.computeIfAbsent(clause.getKey(), k -> new HashSet<>());
          for (final FuzzyExpansion expansion : clause.getValue())
            clauseKeys.add(expansion.key());
        }
      return keys;
    }
  }

  /**
   * The order Lucene's FuzzyQuery keeps its expansions in (TopTermsRewrite over FuzzyTermsEnum): the higher boost first, and of two
   * terms with the same boost the lower one in term order, which for the UTF-8 bytes Lucene compares is code point order.
   */
  static final Comparator<FuzzyExpansion> BEST_EXPANSION_FIRST = (a, b) -> {
    final int byBoost = Float.compare(b.boost(), a.boost());
    return byBoost != 0 ? byBoost : compareCodePoints(a.token(), b.token());
  };

  /**
   * The boost FuzzyTermsEnum gives a term {@code distance} edits away from a query term of {@code termLength} code points: 1 for
   * the term itself, else {@code 1 - distance / min(token length, termLength)}, so an edit costs more in a shorter term.
   */
  static float fuzzyBoost(final String token, final int distance, final int termLength) {
    if (distance == 0)
      return 1.0f;
    final int minTermLength = Math.min(token.codePointCount(0, token.length()), termLength);
    return 1.0f - (float) distance / (float) minTermLength;
  }

  /** Code point order, which is the order of the UTF-8 bytes both Lucene's terms and the index's keys are sorted by. */
  static int compareCodePoints(final String a, final String b) {
    int i = 0;
    int j = 0;
    while (i < a.length() && j < b.length()) {
      final int ca = a.codePointAt(i);
      final int cb = b.codePointAt(j);
      if (ca != cb)
        return Integer.compare(ca, cb);
      i += Character.charCount(ca);
      j += Character.charCount(cb);
    }
    return Integer.compare(a.length() - i, b.length() - j);
  }

  /**
   * The best {@code max} terms of this bucket a fuzzy clause expands to, best first (see {@link #BEST_EXPANSION_FIRST}). A term
   * counts once it has a live posting here: a deletion marker alone does not make it an expansion. Each distinct key is measured
   * once, however many postings it has.
   * <p>
   * A qualified clause reads the {@code field:} keys. An unqualified one reads the unprefixed tokens and nothing else, an escaped
   * one as the token it stands for, so the walk covers the escaped range too (see {@link FullTextKeys}, issue #12162).
   */
  List<FuzzyExpansion> fuzzyExpansions(final FuzzyQuery query, final int max) {
    final String term = normalizeText(query.getTerm().field(), query.getTerm().text());
    if (term.isEmpty())
      return List.of();

    final String requiredPrefix = term.substring(0, Math.min(query.getPrefixLength(), term.length()));
    final String fieldPrefix = fieldPrefix(query.getTerm().field());

    // The term is as long as the statement wrote it: its code points are worked out once, not for each key it is measured against
    final int[] termPoints = codePointsOf(term);

    // The worst of the best kept so far at the head, so a better term replaces it
    final PriorityQueue<FuzzyExpansion> best = new PriorityQueue<>(Math.min(max, 1024) + 1, BEST_EXPANSION_FIRST.reversed());
    if (!fieldPrefix.isEmpty())
      walkFuzzyExpansions(query, termPoints, fieldPrefix + requiredPrefix, key -> key.substring(fieldPrefix.length()), max, best);
    else {
      final UnaryOperator<String> unqualified = key -> {
        final String token = FullTextKeys.unqualifiedToken(propertyNames, key);
        return token != null && token.startsWith(requiredPrefix) ? token : null;
      };
      walkFuzzyExpansions(query, termPoints, requiredPrefix, unqualified, max, best);
      if (!requiredPrefix.isEmpty() && FullTextKeys.qualifies(propertyNames) && !FullTextKeys.onlyEscapes(requiredPrefix))
        walkFuzzyExpansions(query, termPoints, FullTextKeys.ESCAPE + requiredPrefix, unqualified, max, best);
    }

    final List<FuzzyExpansion> result = new ArrayList<>(best);
    result.sort(BEST_EXPANSION_FIRST);
    return result;
  }

  /**
   * Walks the keys that start with {@code searchPrefix} (every key when it is empty) and keeps in {@code best} the {@code max} best
   * terms within the clause's edit distance, each with its postings. {@code tokenOf} answers the token a key holds for this clause,
   * or null for a key the clause does not read.
   * <p>
   * A key is measured once, at its first posting. Its postings are kept only while it can still enter {@code best}, and a term pushed
   * out of {@code best} takes its postings with it, so what the walk holds is bounded by {@code max} terms and their postings: the
   * postings the matching of the clause would read anyway, which it now takes from here (issue #12477).
   */
  private void walkFuzzyExpansions(final FuzzyQuery query, final int[] term, final String searchPrefix,
      final UnaryOperator<String> tokenOf, final int max, final PriorityQueue<FuzzyExpansion> best) {
    final int maxEdits = query.getMaxEdits();
    final boolean transpositions = query.getTranspositions();
    final int termLength = term.length;
    final boolean rangeScan = !searchPrefix.isEmpty();

    final IndexCursor cursor = index.iterateUnderlying(true, rangeScan ? new String[] { searchPrefix } : null, true);
    long read = 0L;
    // The key whose postings are being read, and when it is a candidate for best: its token, its boost and its postings so far
    String currentKey = null;
    String candidateToken = null;
    float candidateBoost = 0.0f;
    RID[] postings = new RID[16];
    int count = 0;
    boolean live = false;
    try {
      while (cursor.hasNext()) {
        tick();
        ++read;
        final RID rid = cursor.next().getIdentity();
        final Object[] keys = cursor.getKeys();
        if (keys == null || keys.length == 0 || keys[0] == null)
          continue;
        final String key = keys[0].toString();
        if (!key.equals(currentKey)) {
          if (candidateToken != null && live)
            offer(best, max, new FuzzyExpansion(currentKey, candidateToken, candidateBoost, Arrays.copyOf(postings, count)));
          currentKey = key;
          candidateToken = null;
          count = 0;
          live = false;
          if (!key.startsWith(searchPrefix)) {
            if (rangeScan && compareCodePoints(key, searchPrefix) > 0)
              break;
            continue;
          }
          final String token = tokenOf.apply(key);
          if (token == null)
            continue;
          final int distance = fuzzyDistance(token, term, transpositions, maxEdits);
          chargeCharacters(token.length());
          if (distance > maxEdits)
            continue;
          final float boost = fuzzyBoost(token, distance, termLength);
          // A term no better than the worst of a full best cannot enter it: its postings are not kept
          if (best.size() >= max && BEST_EXPANSION_FIRST.compare(new FuzzyExpansion(key, token, boost, null), best.peek()) >= 0)
            continue;
          candidateToken = token;
          candidateBoost = boost;
        }
        if (candidateToken == null)
          continue;
        if (count == postings.length)
          postings = Arrays.copyOf(postings, count << 1);
        postings[count++] = rid;
        // a term counts once it has a live posting here: a deletion marker alone does not make it an expansion
        if (rid.getBucketId() >= 0)
          live = true;
      }
      if (candidateToken != null && live)
        offer(best, max, new FuzzyExpansion(currentKey, candidateToken, candidateBoost, Arrays.copyOf(postings, count)));
    } finally {
      cursor.close();
      postingsRead.addAndGet(read);
    }
  }

  /** Keeps {@code expansion} in {@code best} when it is among the {@code max} best, pushing the worst out. */
  private static void offer(final PriorityQueue<FuzzyExpansion> best, final int max, final FuzzyExpansion expansion) {
    if (best.size() < max)
      best.add(expansion);
    else if (BEST_EXPANSION_FIRST.compare(expansion, best.peek()) < 0) {
      best.poll();
      best.add(expansion);
    }
  }

  /**
   * Chooses, for every fuzzy clause of a query, the terms it expands to across all the given buckets (issue #12462): those of one
   * type, or those of every type of a logical index (issue #12478). Lucene's FuzzyQuery keeps the best {@code maxExpansions} terms of
   * the whole index; a bucket, or a type, choosing its own best ones would let a search over n of them expand to n times as many.
   * The ranking depends on the term alone, so the best ones overall are among the best ones of each bucket, and each bucket keeps
   * the postings of its chosen terms from the one walk that ranked them (issue #12477).
   * <p>
   * Each bucket parses the query with its own index, whose analyzer and properties are those of its type, and the terms of a clause
   * are chosen across the buckets whose parse holds it. The cap of a clause is the largest {@code fuzzyMaxExpansions} of those
   * buckets: a bucket of a type with a smaller cap is held to the cap of the search, as one Lucene index over them would be.
   * <p>
   * Answers {@link FuzzySelection#NONE} when there is nothing to choose across buckets: a single bucket, or no fuzzy clause.
   */
  static FuzzySelection selectFuzzyExpansions(final List<LSMTreeFullTextIndex> bucketIndexes, final String queryText,
      final WorkGuard guard, final List<String> restrictedFields) {
    if (bucketIndexes.size() < 2)
      return FuzzySelection.NONE;

    final List<FullTextQueryExecutor> executors = new ArrayList<>(bucketIndexes.size());
    final List<List<FuzzyQuery>> clausesByBucket = new ArrayList<>(bucketIndexes.size());
    // per distinct clause, the cap of the search: the largest of the buckets that hold it
    final Map<FuzzyQuery, Integer> caps = new LinkedHashMap<>();
    for (final LSMTreeFullTextIndex ftIndex : bucketIndexes) {
      final FullTextQueryExecutor executor = new FullTextQueryExecutor(ftIndex, guard, restrictedFields, null);
      final List<FuzzyQuery> clauses = new ArrayList<>();
      collectFuzzyQueries(executor.parseQuery(queryText), clauses);
      executors.add(executor);
      clausesByBucket.add(clauses);
      for (final FuzzyQuery clause : clauses)
        caps.merge(clause, executor.maxExpansions(), Math::max);
    }
    if (caps.isEmpty())
      return FuzzySelection.NONE;

    final FuzzySelection selection = new FuzzySelection();
    final List<List<FuzzyExpansion>> perBucket = new ArrayList<>(bucketIndexes.size());
    for (final Map.Entry<FuzzyQuery, Integer> clause : caps.entrySet()) {
      final FuzzyQuery fuzzy = clause.getKey();
      final int max = clause.getValue();

      perBucket.clear();
      final Map<String, FuzzyExpansion> union = new HashMap<>();
      for (int i = 0; i < executors.size(); i++) {
        final List<FuzzyExpansion> expansions = clausesByBucket.get(i).contains(fuzzy) ?
            executors.get(i).fuzzyExpansions(fuzzy, max) :
            null;
        perBucket.add(expansions);
        if (expansions != null)
          for (final FuzzyExpansion expansion : expansions)
            union.putIfAbsent(expansion.key(), expansion);
      }

      final List<FuzzyExpansion> ranked = new ArrayList<>(union.values());
      ranked.sort(BEST_EXPANSION_FIRST);
      final Set<String> chosen = new HashSet<>();
      for (int i = 0; i < ranked.size() && i < max; i++)
        chosen.add(ranked.get(i).key());

      for (int i = 0; i < executors.size(); i++) {
        final List<FuzzyExpansion> expansions = perBucket.get(i);
        if (expansions == null)
          continue;
        final List<FuzzyExpansion> kept = new ArrayList<>(Math.min(expansions.size(), chosen.size()));
        for (final FuzzyExpansion expansion : expansions)
          if (chosen.contains(expansion.key()))
            kept.add(expansion);
        selection.put(bucketIndexes.get(i), fuzzy, kept);
      }
    }
    return selection;
  }

  /** Every fuzzy clause of a query, wherever {@link #collectMatches} reaches it, a prohibited one included. */
  private static void collectFuzzyQueries(final Query query, final List<FuzzyQuery> fuzzyQueries) {
    if (query instanceof final BooleanQuery bq) {
      for (final BooleanClause clause : bq.clauses())
        collectFuzzyQueries(clause.query(), fuzzyQueries);
    } else if (query instanceof final BoostQuery bq)
      collectFuzzyQueries(bq.getQuery(), fuzzyQueries);
    else if (query instanceof final FuzzyQuery fq)
      fuzzyQueries.add(fq);
  }

  /**
   * The edit distance Lucene's FuzzyQuery matches by (issue #12165): over code points, with a transposition of two adjacent
   * characters counted as one edit when the query allows transpositions, which it does by default (the optimal string alignment
   * distance), and as two otherwise. Answers the distance when it is at most {@code maxEdits}, and {@code maxEdits + 1} for any
   * larger one: a measure is only ever asked whether a term is within the edits the clause allows, so what lies past them is not
   * worked out. The lengths alone settle most pairs, and the rest are measured in a band of {@code maxEdits} cells on each side of
   * the diagonal, which is all a path of at most {@code maxEdits} edits can reach, so a measure costs the length of the shorter
   * text times {@code 2 * maxEdits + 1} however long both are.
   * <p>
   * The term is given as its code points: the caller works them out once and measures every key against them.
   */
  static int fuzzyDistance(final String token, final int[] term, final boolean transpositions, final int maxEdits) {
    final int length = token.length();
    // A code point takes one or two chars, so the chars bound the code points from both sides. A key that is too short or too long
    // for the term to be within reach is turned away from its length, without being read
    if (length < term.length - maxEdits || ((length + 1) >>> 1) > term.length + maxEdits)
      return maxEdits + 1;
    final int count = token.codePointCount(0, length);
    if (Math.abs(count - term.length) > maxEdits)
      return maxEdits + 1;
    return bandedDistance(codePointsOf(token, count), term, transpositions, maxEdits);
  }

  /** {@link #fuzzyDistance(String, int[], boolean, int)} for a term not worked out as code points yet: a single measure. */
  static int fuzzyDistance(final String token, final String term, final boolean transpositions, final int maxEdits) {
    return fuzzyDistance(token, codePointsOf(term), transpositions, maxEdits);
  }

  /** The code points of a text: a character outside the basic plane, which a text holds as two chars, is one of them. */
  static int[] codePointsOf(final String text) {
    return codePointsOf(text, text.codePointCount(0, text.length()));
  }

  private static int[] codePointsOf(final String text, final int count) {
    final int[] points = new int[count];
    for (int i = 0, n = 0; n < count; n++) {
      final int point = text.codePointAt(i);
      points[n] = point;
      i += Character.charCount(point);
    }
    return points;
  }

  /**
   * The optimal string alignment distance of two texts within {@code maxEdits}, or {@code maxEdits + 1}. A path of at most
   * {@code maxEdits} edits never leaves the cells whose column is within {@code maxEdits} of their row (each step off the diagonal
   * is an edit, and a transposition stays on it), so only those cells are kept: row {@code i} holds the columns
   * {@code i - maxEdits .. i + maxEdits}, the cell of column {@code j} at {@code j - i + maxEdits}. A cell past {@code maxEdits}
   * is kept as {@code maxEdits + 1}, which no later cell can bring back under it. The measure stops as soon as every cell of the
   * rows a later one can read from is past {@code maxEdits}. The lengths differ by at most {@code maxEdits}.
   */
  private static int bandedDistance(final int[] s, final int[] t, final boolean transpositions, final int maxEdits) {
    final int n = s.length;
    final int m = t.length;
    final int over = maxEdits + 1;
    final int width = 2 * maxEdits + 1;
    int[] beforePrevious = new int[width];
    int[] previous = new int[width];
    int[] current = new int[width];
    // row 0: the distance of the first j characters of the term to nothing is j
    for (int d = 0; d < width; d++) {
      final int j = d - maxEdits;
      previous[d] = j >= 0 && j <= m ? j : over;
    }
    int previousMin = 0;
    for (int i = 1; i <= n; i++) {
      int rowMin = over;
      for (int d = 0; d < width; d++) {
        final int j = i + d - maxEdits;
        int distance;
        if (j < 0 || j > m)
          distance = over;
        else if (j == 0)
          distance = i;
        else {
          // previous[d] is the cell up and to the left, previous[d + 1] the one above, current[d - 1] the one to the left
          distance = previous[d] + (s[i - 1] == t[j - 1] ? 0 : 1);
          if (d + 1 < width && previous[d + 1] + 1 < distance)
            distance = previous[d + 1] + 1;
          if (d > 0 && current[d - 1] + 1 < distance)
            distance = current[d - 1] + 1;
          if (transpositions && i > 1 && j > 1 && s[i - 1] == t[j - 2] && s[i - 2] == t[j - 1] && beforePrevious[d] + 1 < distance)
            distance = beforePrevious[d] + 1;
          if (distance > over)
            distance = over;
        }
        current[d] = distance;
        if (distance < rowMin)
          rowMin = distance;
      }
      // Every cell of the next row is read from this row and the one before it (a transposition) only
      if (rowMin > maxEdits && (!transpositions || previousMin > maxEdits))
        return over;
      previousMin = rowMin;
      final int[] recycled = beforePrevious;
      beforePrevious = previous;
      previous = current;
      current = recycled;
    }
    return Math.min(previous[m - n + maxEdits], over);
  }

  private void collectRegexpMatches(final RegexpClause query, final Map<RID, AtomicInteger> scoreMap) {
    final String field = query.getTerm().field();
    final String asWritten = query.getTerm().text();
    // Only the literal text is folded as the stored tokens are: a letter of the syntax keeps its case, or \D would read \d
    // and \p{L} would not compile (issue #14673)
    final String regexText = FullTextQueryParsers.foldRegexpLiterals(asWritten, literal -> normalizeText(field, literal));
    if (regexText.isEmpty())
      return;

    final Pattern regex = FullTextQueryParsers.compileRegexp(regexText, asWritten);

    // A user-supplied regexp query (/pattern/ syntax) is matched against every token in what is, absent a literal
    // prefix, a full index scan (issue #5886) - one shared deadline for the whole scan, not a fresh one per token,
    // otherwise a crafted index could still tie the thread up for token count * regexTimeout.
    final long deadline = TimeBoundRegex.newDeadline(GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(index.getDatabase()));

    matchTokens(field, "", token -> TimeBoundRegex.matchesUntil(regex, token, deadline), scoreMap);
  }

  /**
   * Collects the postings of every token of the clause's field that starts with {@code prefix} and passes {@code matcher}: the one
   * walk of the prefix, wildcard, fuzzy and regexp clauses. A qualified clause reads the {@code field:} keys. An unqualified one reads
   * the unprefixed tokens and nothing else: on a multi-property index the {@code field:} keys share the key space with them, and an
   * unprefixed token that would read as one is stored escaped (see {@link FullTextKeys}), so the walk covers the escaped range too and
   * matches the token itself (issue #12162).
   */
  private void matchTokens(final String field, final String prefix, final Predicate<String> matcher,
      final Map<RID, AtomicInteger> scoreMap) {
    final float boost = boostFor(field);
    final String fieldPrefix = fieldPrefix(field);
    if (!fieldPrefix.isEmpty()) {
      final String searchPrefix = fieldPrefix + prefix;
      iterateAndMatch(searchPrefix, key -> key.startsWith(searchPrefix) && matcher.test(key.substring(fieldPrefix.length())),
          scoreMap, boost);
      return;
    }

    final KeyMatcher unqualified = key -> {
      final String token = FullTextKeys.unqualifiedToken(propertyNames, key);
      return token != null && token.startsWith(prefix) && matcher.test(token);
    };
    iterateAndMatch(prefix.isEmpty() ? null : prefix, unqualified, scoreMap, boost);
    if (!prefix.isEmpty() && FullTextKeys.qualifies(propertyNames) && !FullTextKeys.onlyEscapes(prefix))
      iterateAndMatch(FullTextKeys.ESCAPE + prefix, unqualified, scoreMap, boost);
  }

  /**
   * Iterates the underlying index from the given start key and accumulates RIDs whose keys pass the matcher.
   * Stops as soon as the matcher rejects a key when {@code startKey} is non-null (since keys are sorted
   * and a non-prefix means we've left the relevant range). When {@code startKey} is null, performs a full
   * scan and applies the matcher to every key.
   */
  private void iterateAndMatch(final String startKey, final KeyMatcher matcher, final Map<RID, AtomicInteger> scoreMap,
      final float boost) {
    iterateAndMatch(startKey, null, matcher, scoreMap, boost);
  }

  /**
   * {@link #iterateAndMatch(String, KeyMatcher, Map, float)} that, given a {@code lastKey}, stops past that key rather than past
   * the keys starting with {@code startKey}.
   */
  private void iterateAndMatch(final String startKey, final String lastKey, final KeyMatcher matcher,
      final Map<RID, AtomicInteger> scoreMap, final float boost) {
    final boolean rangeScan = startKey != null;
    final IndexCursor cursor = index.iterateUnderlying(true,
        rangeScan ? new String[] { startKey } : null, true);
    // Per-expanded-key document frequency for this walk, accumulated in a primitive cell (one allocation per distinct key
    // rather than a boxed Long per posting) and flushed once the range has been consumed.
    final Map<String, long[]> walkFrequencies = new HashMap<>();
    long read = 0L;
    try {
      while (cursor.hasNext()) {
        tick();
        ++read;
        final RID rid = cursor.next().getIdentity();
        final Object[] keys = cursor.getKeys();
        if (keys == null || keys.length == 0 || keys[0] == null)
          continue;
        final String key = keys[0].toString();
        if (matcher.matches(key)) {
          recordScoringToken(key, boost);
          // Deletion markers carry a negative bucket id and must not inflate the document frequency.
          if (rid.getBucketId() >= 0)
            ++walkFrequencies.computeIfAbsent(key, k -> new long[1])[0];
          if (!tokensOnly)
            scoreMap.computeIfAbsent(rid, k -> new AtomicInteger(0)).incrementAndGet();
        } else if (lastKey != null ? compareCodePoints(key, lastKey) > 0 :
            rangeScan && key.compareTo(startKey) > 0 && !key.startsWith(startKey)) {
          break;
        }
      }
    } finally {
      // the walk usually stops on the prefix boundary rather than on exhaustion, so this is the common path, not the
      // exceptional one: a compacted-series cursor left registered would keep a retired file alive until restart
      cursor.close();
      postingsRead.addAndGet(read);
    }

    for (final Map.Entry<String, long[]> frequency : walkFrequencies.entrySet())
      recordDocumentFrequency(frequency.getKey(), frequency.getValue()[0]);
  }

  /**
   * One unit of matching work: a posting read or a match combined. Checks {@link #guard} every 1024 of them, so a cancelled
   * or timed-out statement stops inside the walk rather than once the whole search is over (issue #9894).
   */
  private void tick() {
    guard.checkPeriodically(++guardTicks);
  }

  /**
   * The characters of a key measured against a fuzzy term: what one measure costs depends on the length of the key, which
   * {@link #tick} counting a key as one does not see, so a walk over long keys checks {@link #guard} every
   * {@link #GUARD_CHARACTERS_PER_CHECK} characters measured as well.
   */
  private void chargeCharacters(final int characters) {
    guardCharacters += characters;
    if (guardCharacters >= GUARD_CHARACTERS_PER_CHECK) {
      guardCharacters = 0;
      guard.check();
    }
  }

  /**
   * Builds the index search key by prefixing the field name when needed. Multi-property indexes store entries as
   * {@code fieldName:token}; unqualified terms (see {@link #isUnqualified(String)}) target the unprefixed tokens, under the key
   * {@link FullTextKeys#unqualifiedKey} stores them with (issue #12162). The
   * prefix is the field name in the spelling the postings use (see {@link #fieldPrefix(String)}), which is the ONLY way
   * a key may be built on the query side: every collector goes through here or through {@code fieldPrefix}, so the
   * read path cannot derive a key the write path never stored (issue #7000).
   */
  private String buildSearchKey(final String field, final String text) {
    return isUnqualified(field) ? FullTextKeys.unqualifiedKey(propertyNames, text) : fieldPrefix(field) + text;
  }

  /**
   * The {@code fieldName:} prefix a qualified clause has to match, or the empty string for an unqualified one. The name
   * is resolved to the spelling {@link LSMTreeFullTextIndex#put} used, which for a property indexed with a modifier is
   * the modifier-qualified one ({@code keywords by item}) rather than the base name a query can write ({@code keywords}),
   * so a {@code BY ITEM} property is reachable by its declared name (issue #7000). A qualifier that names no indexed
   * property is kept verbatim, and matches nothing, as before.
   */
  private String fieldPrefix(final String field) {
    return isUnqualified(field) ? "" : storedField(field) + ":";
  }

  /**
   * The spelling of a qualified field the postings use, or the qualifier itself when it names no indexed property. The
   * one resolution shared by key building and analyzer normalization, so the two cannot disagree on which field a
   * clause is about.
   */
  private String storedField(final String field) {
    final String storedField = storedFieldFor(propertyNames, field);
    return storedField != null ? storedField : field;
  }

  /**
   * Answers the indexed property a query qualifier names, in the spelling the POSTINGS use, or {@code null} when the
   * qualifier names no indexed property. Kept next to {@link #isUnqualified(List, String)} because it is the other half
   * of the same rule, consulted by both full-text query paths: this executor and the direct {@code get()} lookup in
   * {@link LSMTreeFullTextIndex#parseQueryTerms}.
   * <p>
   * The two spellings differ for a property indexed with a modifier: {@link LSMTreeFullTextIndex#put} prefixes tokens
   * with the index's own property name ({@code obj.hd by item}) while a query can only write the base name
   * ({@code obj.hd}) - the modified one carries spaces and would not survive the parser. Matching on the base name and
   * answering with the stored one is what lets a field-qualified lookup reach those postings at all. The direct path
   * had this rule and the executor did not, which is issue #7000's second defect.
   */
  static String storedFieldFor(final List<String> propertyNames, final String qualifier) {
    if (propertyNames == null || qualifier == null)
      return null;
    for (final String property : propertyNames)
      if (property.equals(qualifier) || Index.basePropertyName(property).equals(qualifier))
        return property;
    return null;
  }

  /**
   * Normalizes a wildcard / fuzzy / regexp term the way the analyzer normalizes the tokens it stores, so both sides
   * fold identically whatever the analyzer: lower-casing for the standard analyzer, nothing at all for a
   * case-preserving one such as {@code WhitespaceAnalyzer}, where an unconditional {@code toLowerCase} turned
   * {@code Fo*} into a prefix the stored {@code Foo} could never match (issue #7000). This is also what the Lucene
   * QueryParser itself does for the prefix, wildcard and fuzzy forms. The regexp form reaches the executor as written, and
   * only its literal text goes through here (see {@link FullTextQueryParsers#foldRegexpLiterals}).
   */
  private String normalizeText(final String field, final String text) {
    if (text == null || text.isEmpty())
      return "";
    // Normalized under the one field name the write path tokenizes every property under (LSMTreeFullTextIndex.tokenize),
    // not under the query's qualifier: a field-aware analyzer folds by that name, and the stored tokens are what the
    // pattern has to match. A clause qualified to a property with an analyzer of its own is folded by it (issue #12163);
    // every other clause by the plain query analyzer, never by the parser's per-field wrapper, which would pick the
    // analyzer of a property that happens to be named like that internal field name.
    final Analyzer propertyAnalyzer = isUnqualified(field) ? null : index.getPropertyAnalyzer(storedField(field));
    return (propertyAnalyzer != null ? propertyAnalyzer : index.getAnalyzer()).normalize(LSMTreeFullTextIndex.ANALYZED_FIELD, text)
        .utf8ToString();
  }

  /**
   * Extracts the longest literal prefix of a wildcard pattern (everything before the first
   * {@code *}, {@code ?}, or escaped char that introduces non-literal matching).
   */
  private static String extractLiteralPrefix(final String pattern) {
    final StringBuilder sb = new StringBuilder();
    for (int i = 0; i < pattern.length(); i++) {
      final char c = pattern.charAt(i);
      if (c == '*' || c == '?')
        break;
      if (c == '\\' && i + 1 < pattern.length()) {
        sb.append(pattern.charAt(i + 1));
        i++;
        continue;
      }
      sb.append(c);
    }
    return sb.toString();
  }

  /**
   * Converts a Lucene-style wildcard pattern (using {@code *} and {@code ?}) to a {@link Pattern}.
   * Other regex metacharacters in the input are escaped so they match literally. As in Lucene's WildcardQuery, the pattern is read
   * by code point, so a character above U+FFFF is quoted whole instead of as two halves that never match a token, and {@code ?} and
   * {@code *} match any character, a line terminator included (issue #14672).
   */
  private static Pattern wildcardToRegex(final String wildcard) {
    final StringBuilder sb = new StringBuilder(wildcard.length() + 8);
    final StringBuilder literal = new StringBuilder();
    sb.append('^');
    for (int i = 0; i < wildcard.length(); ) {
      int c = wildcard.codePointAt(i);
      i += Character.charCount(c);
      if (c == '*' || c == '?') {
        appendQuoted(sb, literal);
        sb.append(c == '*' ? ".*" : ".");
      } else {
        if (c == '\\' && i < wildcard.length()) {
          c = wildcard.codePointAt(i);
          i += Character.charCount(c);
        }
        literal.appendCodePoint(c);
      }
    }
    appendQuoted(sb, literal);
    sb.append('$');
    return Pattern.compile(sb.toString(), Pattern.DOTALL);
  }

  /** Appends the pending literal run of a wildcard pattern as one quoted block, then empties it. */
  private static void appendQuoted(final StringBuilder sb, final StringBuilder literal) {
    if (literal.isEmpty())
      return;
    sb.append(Pattern.quote(literal.toString()));
    literal.setLength(0);
  }

  @FunctionalInterface
  private interface KeyMatcher {
    boolean matches(String key);
  }
}
