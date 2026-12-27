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
package com.arcadedb.function.sql.text;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.FullTextRecordScorer;
import com.arcadedb.index.fulltext.FullTextPostingsReuse;
import com.arcadedb.index.fulltext.FullTextRecordCheck;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.IndexedFunctionPushdown;
import com.arcadedb.query.sql.executor.IndexedMatchSource;
import com.arcadedb.query.sql.executor.RIDFilter;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.schema.DocumentType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * One full-text search of a {@code SEARCH_INDEX} or {@code SEARCH_FIELDS} call - an index, a query, and the fields the
 * query's unqualified clauses are restricted to - answered both ways the SQL engine asks for it: per record, as the
 * condition's boolean with its {@code $score}, and as the indexed fetch of the records that match (issues #9895, #9909,
 * #9910). Both functions share it, so a field-restricted search is the same search, with the same caches and the same
 * pushdowns, as one through the index's name.
 * <p>
 * The matches are cached in the command context for the statement, under a key the query string is part of: the opaque
 * cache rather than the variable namespace, which reads a '.' in a key as a nested {@code $var.field} path (issue #4734).
 * A second key holds a SUBSET of the matches with the scores the complete search gives them: the best ones a pushed-down
 * limit kept, or those a RID filter let through. A record among them matches without running the complete search. A
 * third key holds the search prepared to score a record from its own values (issue #11683), which answers the rows of a
 * target far smaller than the matches without the complete search either.
 * <p>
 * The matches are RIDs, and each record is read when its row is asked for. A commit in between can delete a match and give its RID
 * to another record, or take the words out of it: a record read after such a commit is held to the query again, on the record
 * itself, before it is answered (issue #16074, see {@link Overlap}). A search no commit overlaps checks nothing.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class FullTextFunctionSearch {
  // Test-only: how many times a statement computed every match of a search (issue #11683). Nothing in production reads it; a
  // JVM-wide counter is safe to assert on because this module's tests run sequentially in one fork.
  private static final AtomicLong completeSearches = new AtomicLong();

  private final List<TypeIndex> indexes;
  private final String       query;
  private final List<String> restrictedFields;
  private final String       cacheKey;
  private final String       subsetCacheKey;
  private final String       recordsCacheKey;
  private final String       overlapCacheKey;

  /**
   * @param restrictedFields the properties the query's unqualified clauses are searched in, or null for every property of
   *                         the index
   */
  FullTextFunctionSearch(final TypeIndex index, final String query, final List<String> restrictedFields) {
    this(List.of(index), index.getName(), query, restrictedFields);
  }

  /**
   * The search of a logical index over several types (issue #11014): the per-type indexes are searched one after the other and
   * their matches merged by score, as the openCypher procedures do. A record belongs to one type, so no two indexes match the same
   * RID. BM25 statistics are those of each per-type index, so a score is relative to the index of its own type.
   *
   * @param name the name the statement used, which keys the cache
   */
  FullTextFunctionSearch(final List<TypeIndex> indexes, final String name, final String query,
      final List<String> restrictedFields) {
    this.indexes = indexes;
    this.query = query;
    this.restrictedFields = restrictedFields;
    if (restrictedFields == null) {
      this.cacheKey = "search_index:" + name + ":" + query;
      this.subsetCacheKey = "search_index_best:" + name + ":" + query;
      this.recordsCacheKey = "search_index_records:" + name + ":" + query;
      this.overlapCacheKey = "search_index_overlap:" + name + ":" + query;
    } else {
      this.cacheKey = "search_fields:" + name + ":" + restrictedFields + ":" + query;
      this.subsetCacheKey = "search_fields_best:" + name + ":" + restrictedFields + ":" + query;
      this.recordsCacheKey = "search_fields_records:" + name + ":" + restrictedFields + ":" + query;
      this.overlapCacheKey = "search_fields_overlap:" + name + ":" + restrictedFields + ":" + query;
    }
  }

  static long getCompleteSearchesForTesting() {
    return completeSearches.get();
  }

  /**
   * The condition evaluated on {@code currentRecord}: whether it matches, with its score in {@code $score}. Without a
   * record, a cursor over every match, best first.
   */
  Object evaluate(final Identifiable currentRecord, final CommandContext context) {
    @SuppressWarnings("unchecked")
    Map<RID, Float> allResults = (Map<RID, Float>) context.getCachedValue(cacheKey);

    if (allResults == null && currentRecord != null) {
      // The indexed fetch computed only some of the matches - the best ones a LIMIT needs (issue #9895), or those its
      // @rid conditions let through (issue #9909) - and it is the rows it returned that the plan evaluates this condition
      // on again: a record among them matches, with the score the complete search gives it. Only a record outside them
      // needs the complete search.
      @SuppressWarnings("unchecked")
      final Map<RID, Float> subset = (Map<RID, Float>) context.getCachedValue(subsetCacheKey);
      final Float score = subset != null ? subset.get(currentRecord.getIdentity()) : null;
      if (score != null) {
        // the RID is a match of the search: the record is one too unless a commit since changed what the RID names (issue #16074)
        final boolean matches = isStillAMatch(currentRecord, context);
        context.setVariable("$score", matches ? score : 0f);
        return matches;
      }

      // A record whose postings the search can derive from its own values is answered from them, with the score the complete
      // search gives it: the rows the condition is evaluated on can be far fewer than the matches (issue #11683)
      final float ownScore = scoreOnItsOwn(currentRecord, context);
      if (!Float.isNaN(ownScore)) {
        final boolean matches = ownScore != FullTextRecordScorer.NO_MATCH;
        context.setVariable("$score", matches ? ownScore : 0f);
        return matches;
      }
    }

    if (allResults == null)
      allResults = completeSearch(context);

    if (currentRecord != null) {
      final Float score = allResults.get(currentRecord.getIdentity());
      // as above: the record of a RID the search matched is held to the query once a commit overlapped the search (issue #16074)
      final boolean matches = score != null && isStillAMatch(currentRecord, context);
      // Store the score in $score so that a $score projection works in SELECT, and clear it for a record that does not match
      context.setVariable("$score", matches ? score : 0f);
      return matches;
    }

    final List<IndexCursorEntry> entries = new ArrayList<>(allResults.size());
    for (final Map.Entry<RID, Float> entry : allResults.entrySet())
      entries.add(new IndexCursorEntry(new Object[] { query }, entry.getKey(), entry.getValue()));
    entries.sort((a, b) -> Float.compare(b.floatScore, a.floatScore));
    return new TempIndexCursor(entries);
  }

  /**
   * The matching records in the order the plan asks for - best first (descending score, then ascending RID, so that equal
   * scores come back in a stable order) or RID order - and LAZILY: each record is loaded only when the plan pulls its
   * row, so a {@code LIMIT}, or a consumer that stops early, stops the loading too (issue #9895). The order is a heap built
   * in linear time and popped one row at a time, so a statement that reads k rows of n matches pays O(n + k log n) rather
   * than a full sort.
   * <p>
   * A RID filter is applied to the matches before any of them is scored or loaded (issue #9909). Its predicate on the records,
   * if any, is decided the same way in every bucket an index listing decides it, and tested on the loaded record in the
   * others, so a record loaded there and rejected is skipped (issue #11069).
   * <p>
   * With a limit, best first, the search itself keeps only the best {@code limit} matches, which bounds what scoring
   * retains and what the cache holds. Those are the rows the plan consumes unless one of their records is gone: then the
   * order continues where they end, from the complete search, so the answer never comes up short. The limit is honored
   * only when every record the index can return is of the target type, because the type filter after the fetch would drop
   * the others after the limit counted them. A RID order needs every match to know which come first, so it is never
   * handed the limit; the heap still loads only the rows pulled.
   */
  Iterable<Record> search(final FromClause target, final CommandContext context, final IndexedFunctionPushdown pushdown) {
    if (pushdown.limit() == 0)
      // LIMIT 0 consumes no row: nothing to search
      return List.of();

    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    // before the index is read: no commit published after it can be in what the search reads
    final Overlap overlap = overlap(context);
    final RIDFilter ridFilter = pushdown.ridFilter();
    // A predicate on the records that no index listing decided for a bucket is tested on each record once it is loaded
    // (issue #11069): the general path left those buckets' matches unlimited for it. The top-k path of a limited disjunction of
    // terms tested them already (issue #15355): the check here tests again the image returned, once per row returned
    final RIDFilter recordFilter = ridFilter != null && ridFilter.hasRecordPredicate() ? ridFilter : null;
    final IndexedFunctionPushdown.Order order = pushdown.order();
    final int limit = order == IndexedFunctionPushdown.Order.FUNCTION ? pushdown.limit() : -1;
    // The postings the limited search reads, for the complete search that continues it: both belong to this fetch, so a write
    // between two statements of a script is never missed. Kept only when a filter follows the fetch, which is what pulls the plan
    // past its limit: without one the postings would stay referenced for the iteration for a continuation that a record gone since
    // the index was read is the only reason for
    final FullTextPostingsReuse reuse = pushdown.filtered() ? new FullTextPostingsReuse() : null;
    final Supplier<Map<RID, Float>> complete = () -> {
      @SuppressWarnings("unchecked")
      final Map<RID, Float> allResults = (Map<RID, Float>) context.getCachedValue(cacheKey);
      return allResults != null ? allResults : completeSearch(context, reuse);
    };

    // The Iterable builds a fresh heap on every iterator() call: a plan pulls it once, and re-iterating it re-orders the same
    // matches rather than searching again
    @SuppressWarnings("unchecked")
    final Map<RID, Float> cached = (Map<RID, Float>) context.getCachedValue(cacheKey);
    if (cached != null)
      return new AllMatches(database, cached, ridFilter, recordFilter, order, guard, overlap);

    if (limit < 1 || !returnsOnlyTargetRecords(target, context)) {
      if (ridFilter == null)
        return new AllMatches(database, completeSearch(context), null, null, order, guard, overlap);
      final Map<RID, Float> accepted = searchAll(-1, guard, ridFilter);
      rememberSubset(context, accepted);
      return new AllMatches(database, accepted, null, recordFilter, order, guard, overlap);
    }

    final Map<RID, Float> best = searchAll(limit, guard, ridFilter, reuse);
    // The map holds each bucket's best matches, so up to buckets x limit entries: their union contains the global best
    // `limit`, which is the prefix the iteration trusts
    rememberSubset(context, best);
    // Fewer matches than the limit: no bucket was cut short, so they are all the matches there are
    final boolean truncated = best.size() >= limit;
    return () -> new MatchingRecords(database, best, null, truncated ? limit : -1, truncated ? complete : null, ridFilter,
        recordFilter, order, guard, overlap);
  }

  Object explainScoring(final CommandContext context) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    if (indexes.size() == 1)
      return FullTextSearch.explainScoring(indexes.getFirst(), query, restrictedFields, guard);
    // a logical index: one explanation per member, under its name
    final JSONObject explain = new JSONObject();
    for (final TypeIndex index : indexes)
      explain.put(index.getName(), FullTextSearch.explainScoring(index, query, restrictedFields, guard));
    return explain;
  }

  /** The matches of every index, each searched with the limit and the filter; a limit of -1 is unbounded. */
  private Map<RID, Float> searchAll(final int limit, final WorkGuard guard, final RIDFilter ridFilter) {
    return searchAll(limit, guard, ridFilter, null);
  }

  /**
   * With {@code reuse}, not null, the postings the limited search of this fetch read are scored again by its continuation, with the
   * corpus statistics it scored them with, instead of read again.
   */
  private Map<RID, Float> searchAll(final int limit, final WorkGuard guard, final RIDFilter ridFilter,
      final FullTextPostingsReuse reuse) {
    // a record belongs to one type, so no two indexes match the same RID and the merge never overwrites; each index brings up to
    // `limit` matches, so the plan's own limit trims the union (the best `limit` of it contain the global best). A fuzzy term expands
    // to the best terms of all the indexes together (issue #12478)
    return FullTextSearch.search(indexes, query, limit, guard, restrictedFields, ridFilter, reuse);
  }

  /** Every match with its score, cached for the statement. Stops when the statement is terminated or past its deadline. */
  private Map<RID, Float> completeSearch(final CommandContext context) {
    return completeSearch(context, null);
  }

  /** As {@link #completeSearch(CommandContext)}, scoring the postings in {@code reuse}, if any, where the limited search left them. */
  private Map<RID, Float> completeSearch(final CommandContext context, final FullTextPostingsReuse reuse) {
    completeSearches.incrementAndGet();
    // before the index is read, unless an earlier search of the statement took it already
    overlap(context);
    final Map<RID, Float> allResults = searchAll(-1, WorkGuard.forCommandDeadline(context), null, reuse);
    context.setCachedValue(cacheKey, allResults);
    return allResults;
  }

  /** The state the searches of this statement read the index in, taken before the first of them reads it. */
  private Overlap overlap(final CommandContext context) {
    Overlap overlap = (Overlap) context.getCachedValue(overlapCacheKey);
    if (overlap == null) {
      overlap = new Overlap((DatabaseInternal) context.getDatabase(), indexes, query, restrictedFields, context);
      context.setCachedValue(overlapCacheKey, overlap);
    }
    return overlap;
  }

  /**
   * Whether the record the plan evaluates the condition on, whose RID the search matched, is a match itself: always when no commit
   * overlapped the search, and otherwise when the record still matches the query (issue #16074).
   */
  private boolean isStillAMatch(final Identifiable currentRecord, final CommandContext context) {
    final Overlap overlap = (Overlap) context.getCachedValue(overlapCacheKey);
    return overlap == null || overlap.keeps(currentRecord);
  }

  /**
   * Tells whether the records a search names by RID, read after the search, are of the committed state the search read the index
   * in, and holds a record to the query when they may not be (issue #16074). The matches of a search are RIDs, and a record is read
   * when its row is asked for: in between, a commit can delete a match and give its RID to a new record, or change the values of a
   * match. The signal is the one the fetch of an index uses before it checks a record against its key: the publication sequence
   * of the page manager, taken before the index is read, and whether a REPEATABLE_READ transaction held pages then (it can read the
   * index from a page it pinned long before and the record from a page it reads now, issue #15998).
   * <p>
   * With no commit since, the cost of a row is one read of the sequence. Once one is seen, every record read from then on is
   * checked, on the record alone (see {@link FullTextRecordCheck}).
   * <p>
   * One per search and statement, shared by every fetch and every evaluation of the condition.
   */
  private static final class Overlap {
    private final DatabaseInternal database;
    private final List<TypeIndex>  indexes;
    private final String           query;
    private final List<String>     restrictedFields;
    private final CommandContext   context;
    private final long             sequence;
    private volatile boolean       overlapped;
    private       FullTextRecordCheck check;
    /** The records the fetch checked and answered: the plan evaluates the condition on its rows again, and need not check twice. */
    private       Set<RID>         kept;

    private Overlap(final DatabaseInternal database, final List<TypeIndex> indexes, final String query,
        final List<String> restrictedFields, final CommandContext context) {
      this.database = database;
      this.indexes = indexes;
      this.query = query;
      this.restrictedFields = restrictedFields;
      this.context = context;
      this.sequence = database.getPageManager().getPublicationSequence();
      final TransactionContext tx = database.getTransactionIfExists();
      // an odd sequence is a publication under way: what the search reads can be of either state
      this.overlapped = (sequence & 1) != 0 || tx != null && tx.isRepeatableRead() && tx.holdsPages();
    }

    /** Whether the records read until now are of the state the index was read in. To be asked AFTER the record is read. */
    private boolean isOneState() {
      if (!overlapped && database.getPageManager().getPublicationSequence() != sequence)
        overlapped = true;
      return !overlapped;
    }

    /** Whether a record just read, whose RID the search matched, is a row of the search. */
    private boolean keeps(final Record record) {
      return isOneState() || !(record instanceof final Document document) || matches(document, true);
    }

    /** {@link #keeps(Record)} for the record the plan evaluates the condition on, which another step may have read. */
    private boolean keeps(final Identifiable currentRecord) {
      if (isOneState())
        return true;
      final Record record;
      try {
        record = currentRecord instanceof final Record loaded ? loaded : currentRecord.getRecord(true);
      } catch (final RecordNotFoundException e) {
        // gone since the plan fetched it: answered as before
        return true;
      }
      // a document changed in memory and not saved yet answers other values than the ones the index holds
      if (!(record instanceof final Document document) || document instanceof final MutableDocument mutable && mutable.isDirty())
        return true;
      return matches(document, false);
    }

    /**
     * One record at a time: the rows of a statement can be evaluated by more than one thread, and the check is not thread-safe.
     *
     * @param fetched the record is a row of the fetch, remembered so that the condition evaluated on it later does not check it again
     */
    private synchronized boolean matches(final Document document, final boolean fetched) {
      final RID rid = document.getIdentity();
      if (!fetched && kept != null && kept.contains(rid))
        return true;
      if (check == null)
        check = new FullTextRecordCheck(database, indexes, query, restrictedFields, WorkGuard.forCommandDeadline(context));
      if (!check.matches(document))
        return false;
      if (fetched) {
        if (kept == null)
          kept = new HashSet<>();
        kept.add(rid);
      }
      return true;
    }
  }

  /**
   * The score of {@code currentRecord} computed from the record itself, {@link FullTextRecordScorer#NO_MATCH} when it does not
   * match, or NaN when the complete search has to answer for it (issue #11683). The statement prepares the per-record search once,
   * on its first row, which counts the document frequencies of the query's tokens: the complete search reads every one of those
   * postings at least twice and collects, scores and orders the matches. The rows are then answered from their records for as long
   * as what they analyze (their tokens and their postings) stays below half of those document frequencies; past that the complete
   * search, computed once, is the cheaper answer for the rows still to come, and it gives the rows already answered the same scores.
   */
  private float scoreOnItsOwn(final Identifiable currentRecord, final CommandContext context) {
    RecordScoring scoring = (RecordScoring) context.getCachedValue(recordsCacheKey);
    if (scoring == null) {
      scoring = RecordScoring.prepare(indexes, query, restrictedFields, WorkGuard.forCommandDeadline(context));
      context.setCachedValue(recordsCacheKey, scoring);
    }
    return scoring.score(currentRecord);
  }

  /** The per-record answer of one search in one statement (see {@link #scoreOnItsOwn}). */
  private static final class RecordScoring {
    /** One per index searched, or null once the complete search answers. */
    private List<FullTextRecordScorer> scorers;
    /** How many more postings rows may analyze before the complete search is the cheaper answer. */
    private long                       budget;
    private final long[]               analyzed = new long[1];

    private RecordScoring(final List<FullTextRecordScorer> scorers, final long budget) {
      this.scorers = scorers;
      this.budget = budget;
    }

    private static RecordScoring prepare(final List<TypeIndex> indexes, final String query, final List<String> restrictedFields,
        final WorkGuard guard) {
      final List<FullTextRecordScorer> scorers = new ArrayList<>(indexes.size());
      long documentFrequencies = 0L;
      for (final TypeIndex index : indexes) {
        final FullTextRecordScorer scorer = FullTextRecordScorer.prepare(index, query, restrictedFields, guard);
        if (scorer == null)
          return new RecordScoring(null, 0L);
        scorers.add(scorer);
        documentFrequencies += scorer.getDocumentFrequencies();
      }
      return new RecordScoring(scorers, documentFrequencies / 2);
    }

    private float score(final Identifiable currentRecord) {
      if (scorers == null)
        return Float.NaN;
      if (analyzed[0] >= budget) {
        scorers = null;
        return Float.NaN;
      }
      final RID rid = currentRecord.getIdentity();
      if (rid == null)
        return Float.NaN;

      // The complete search merges the matches of the indexes in order, a later one replacing an earlier one's score for a RID
      float score = FullTextRecordScorer.NO_MATCH;
      Document document = null;
      for (final FullTextRecordScorer scorer : scorers) {
        if (!scorer.covers(rid))
          continue;
        if (document == null) {
          document = indexedValues(currentRecord);
          if (document == null)
            return Float.NaN;
        }
        // every row counts, so that rows without postings still use the budget up
        ++analyzed[0];
        final float own;
        try {
          own = scorer.score(document, analyzed);
        } catch (final RecordNotFoundException e) {
          // a record the target fetched without loading it, deleted by a concurrent commit since: the complete search answers
          return Float.NaN;
        }
        if (Float.isNaN(own))
          return Float.NaN;
        if (own != FullTextRecordScorer.NO_MATCH)
          score = own;
      }
      return score;
    }

    /**
     * The record whose values the index holds postings for, or null when they may not be: a document changed in memory and not
     * saved yet, or no document.
     */
    private static Document indexedValues(final Identifiable currentRecord) {
      final Record record;
      try {
        record = currentRecord instanceof final Record loaded ? loaded : currentRecord.getRecord(true);
      } catch (final RecordNotFoundException e) {
        return null;
      }
      if (!(record instanceof final Document document))
        return null;
      if (document instanceof final MutableDocument mutable && mutable.isDirty())
        return null;
      return document;
    }
  }

  /**
   * Remembers some of the matches with their complete-search scores. The contract {@link #evaluate} relies on: every entry
   * is a match of the complete search, with the score the complete search gives it, since a record found here is answered
   * {@code true} without the complete search. The pushed-down searches only ever drop matches (past the limit, or rejected
   * by the RID filter) and score with corpus-wide statistics, so their results keep it. Two fetches of the same search in one statement (the
   * branches of an OR, each with its own RID filter) each add theirs: their union is still such a subset.
   */
  private void rememberSubset(final CommandContext context, final Map<RID, Float> subset) {
    @SuppressWarnings("unchecked")
    final Map<RID, Float> previous = (Map<RID, Float>) context.getCachedValue(subsetCacheKey);
    if (previous == null || previous.isEmpty())
      context.setCachedValue(subsetCacheKey, subset);
    else {
      final Map<RID, Float> union = new HashMap<>(previous);
      union.putAll(subset);
      context.setCachedValue(subsetCacheKey, union);
    }
  }

  /**
   * Whether every record the index can return passes the type filter the plan applies after the fetch: the index belongs
   * to the target type or to one of its subtypes.
   */
  private boolean returnsOnlyTargetRecords(final FromClause target, final CommandContext context) {
    final Identifier targetType = target != null && target.getItem() != null ? target.getItem().getIdentifier() : null;
    if (targetType == null)
      return false;
    for (final TypeIndex index : indexes) {
      final DocumentType indexType = context.getDatabase().getSchema().getType(index.getTypeName());
      if (indexType == null || !indexType.isSubTypeOf(targetType.getStringValue()))
        return false;
    }
    return true;
  }

  /**
   * Every match of a search (none dropped by a limit), as records in the plan's order or, for the collect step of a FACETS query, as
   * RIDs without loading a record.
   */
  private record AllMatches(DatabaseInternal database, Map<RID, Float> matches, RIDFilter filter, RIDFilter recordFilter,
                            IndexedFunctionPushdown.Order order, WorkGuard guard, Overlap overlap)
      implements Iterable<Record>, IndexedMatchSource.Rids {
    @Override
    public Iterator<Record> iterator() {
      // a fresh heap on every call: re-iterating re-orders the same matches rather than searching again
      return new MatchingRecords(database, matches, filter, -1, null, filter, recordFilter, order, guard, overlap);
    }

    @Override
    public void forEachRid(final IntPredicate bucketFilter, final Predicate<RID> action) {
      int ticks = 0;
      for (final RID rid : matches.keySet()) {
        guard.checkPeriodically(++ticks);
        // the bucket filter first: a bucket the caller may not read is never loaded
        if (!bucketFilter.test(rid.getBucketId()) || filter != null && !filter.accepts(rid))
          continue;
        // a bucket no index listing decided: the records' predicate is tested on the loaded record, as the rows do (issue #11069)
        final boolean filtersRecord = recordFilter != null && !recordFilter.decidesBucket(rid.getBucketId());
        if (!filtersRecord && !database.existsRecord(rid))
          // as the rows skip a record gone since the index was updated (a slot-table check, no record read)
          continue;
        if (filtersRecord || !overlap.isOneState()) {
          // after a commit overlapped the search the RID can name another record, or other values: the record is read and held to
          // the query, as the rows do (issue #16074)
          final Record record;
          try {
            record = database.lookupByRID(rid, true);
          } catch (final RecordNotFoundException e) {
            continue;
          }
          if (record == null || filtersRecord && !recordFilter.acceptsRecord(record) || !overlap.keeps(record))
            continue;
        }
        if (!action.test(rid))
          return;
      }
    }
  }

  /**
   * The matches of a search as records, in the plan's order, each loaded only when it is pulled (issue #9895). The order is
   * a binary heap over parallel arrays rather than a sorted list of map entries: building it is linear, each row pulled
   * costs a logarithmic pop, and a match is held as one reference and, best first, one primitive.
   * <p>
   * When the matches are only the best ones of a search with a limit, the first {@code trustedPrefix} of them are the first
   * of the complete order. Past that point the iteration switches to the complete search and leaves out the rows already served
   * (by RID, see {@link #continueWithCompleteSearch}), which the shared order (score, then RID) makes the rows it would have
   * skipped by count, and keeps each row answered once when it is not.
   */
  private static final class MatchingRecords implements Iterator<Record> {
    private final DatabaseInternal              database;
    private final WorkGuard                     guard;
    private final IndexedFunctionPushdown.Order order;
    /** Applied to the complete search the iteration continues with; it built its first heap from accepted matches. */
    private final RIDFilter                     continuationFilter;
    /** Tests each loaded record against the filter's predicate on the records, or null when there is none (issue #11069). */
    private final RIDFilter                     recordFilter;
    private final Overlap                       overlap;
    private       Supplier<Map<RID, Float>>     complete;
    private       int                           trustedPrefix;
    private       RID[]                         rids;
    private       float[]                       scores;
    private       int                           size;
    private       int                           served;
    private       int                           ticks;
    private       Record                        next;

    /**
     * @param filter the RID filter to apply to {@code matches}, or null when they passed it already
     */
    private MatchingRecords(final DatabaseInternal database, final Map<RID, Float> matches, final RIDFilter filter,
        final int trustedPrefix, final Supplier<Map<RID, Float>> complete, final RIDFilter continuationFilter,
        final RIDFilter recordFilter, final IndexedFunctionPushdown.Order order, final WorkGuard guard, final Overlap overlap) {
      this.database = database;
      this.overlap = overlap;
      this.guard = guard;
      this.order = order;
      this.trustedPrefix = trustedPrefix;
      this.complete = complete;
      this.continuationFilter = continuationFilter;
      this.recordFilter = recordFilter;
      buildHeap(matches, filter, null);
    }

    @Override
    public boolean hasNext() {
      if (next == null)
        next = advance();
      return next != null;
    }

    @Override
    public Record next() {
      if (!hasNext())
        throw new NoSuchElementException();
      final Record record = next;
      next = null;
      return record;
    }

    private Record advance() {
      while (true) {
        if (served == trustedPrefix && complete != null)
          continueWithCompleteSearch();
        if (size == 0)
          return null;

        final RID rid = pop();
        ++served;
        // A load can be I/O: check before every one, as the fetch steps do between rows (issue #9894)
        guard.check();
        try {
          final Record record = database.lookupByRID(rid, true);
          // A record read after a commit overlapped the search is held to the query: the commit can have given the RID to another
          // record, or taken the words out of this one (issue #16074). A record dropped counts as one that is gone
          if (record != null && (recordFilter == null || recordFilter.acceptsRecord(record)) && overlap.keeps(record))
            return record;
        } catch (final RecordNotFoundException e) {
          // Record was deleted since the index was last updated, skip it
        }
      }
    }

    /**
     * The best matches are used up and more rows are pulled: continue in the order of the complete search, without the rows
     * already served. Those are skipped by RID, not by count: when the complete search puts the rest in the order the best matches
     * would have given it (equal scores are broken by RID, so the order is total) both are the same rows, but a commit between the
     * two searches, or a query shape the complete search reads again, can order the rest differently, and a count would then repeat
     * some rows and drop others.
     */
    private void continueWithCompleteSearch() {
      final Supplier<Map<RID, Float>> search = complete;
      complete = null;
      trustedPrefix = -1;
      // pop() leaves the rows it served behind the heap, in the tail of its array
      final Set<RID> done = HashSet.newHashSet(Math.max(12, served));
      for (int i = size; i < size + served; i++)
        done.add(rids[i]);
      buildHeap(search.get(), continuationFilter, done);
    }

    private void buildHeap(final Map<RID, Float> matches, final RIDFilter filter, final Set<RID> skip) {
      final boolean byScore = order == IndexedFunctionPushdown.Order.FUNCTION;
      rids = new RID[matches.size()];
      scores = byScore ? new float[rids.length] : null;
      size = 0;
      for (final Map.Entry<RID, Float> entry : matches.entrySet()) {
        guard.checkPeriodically(++ticks);
        final RID rid = entry.getKey();
        if (filter != null && !filter.accepts(rid) || skip != null && skip.contains(rid))
          continue;
        rids[size] = rid;
        if (byScore)
          scores[size] = entry.getValue();
        ++size;
      }
      for (int parent = size / 2 - 1; parent >= 0; parent--) {
        guard.checkPeriodically(++ticks);
        siftDown(parent);
      }
    }

    private RID pop() {
      final RID first = rids[0];
      --size;
      rids[0] = rids[size];
      // the row served stays behind the heap, where the continuation reads which rows it must not answer again
      rids[size] = first;
      if (scores != null)
        scores[0] = scores[size];
      if (size > 1)
        siftDown(0);
      return first;
    }

    private void siftDown(int position) {
      while (true) {
        final int left = 2 * position + 1;
        if (left >= size)
          return;
        final int right = left + 1;
        final int first = right < size && precedes(right, left) ? right : left;
        if (!precedes(first, position))
          return;
        final RID rid = rids[position];
        rids[position] = rids[first];
        rids[first] = rid;
        if (scores != null) {
          final float score = scores[position];
          scores[position] = scores[first];
          scores[first] = score;
        }
        position = first;
      }
    }

    /** Whether entry {@code a} comes before entry {@code b}: best first by score then RID, or in RID order. */
    private boolean precedes(final int a, final int b) {
      return switch (order) {
        case RID_ASC -> rids[a].compareTo(rids[b]) < 0;
        case RID_DESC -> rids[a].compareTo(rids[b]) > 0;
        case FUNCTION -> {
          final int byScore = Float.compare(scores[a], scores[b]);
          yield byScore != 0 ? byScore > 0 : rids[a].compareTo(rids[b]) < 0;
        }
      };
    }
  }
}
