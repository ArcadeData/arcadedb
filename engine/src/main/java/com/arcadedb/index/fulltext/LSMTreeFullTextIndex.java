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

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentIndexer;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.IndexMaintenanceReads;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexFactoryHandler;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.InvalidIndexDefinitionException;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.index.lsm.FullTextPostingRID;
import com.arcadedb.index.lsm.LSMTreeIndexPostings;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.schema.IndexBuilder;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.DelegatingAnalyzerWrapper;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.logging.Level;

/**
 * Full Text index implementation based on LSM-Tree index.
 * In order to support a full-text index, we leverage on the Lucene ecosystem in terms of Analyzer, Tokenizers, and stemmers, but leaving the current efficient
 * LSM-Tree implementation with the management for ACID(ity), bg compaction, wal, replication, ha, etc.
 * <br>
 * The idea to index a text is:
 * <br>
 * parse the text with the configured analyzer. The analyzer uses a tokenizer that splits the text into words, then the stemmer extracts the stem of each word.
 * In the end, the stop words are removed. The output of this phase is an array of strings to be indexed.
 * Put all the strings from the resulting array in the underlying LSM index with the RID as value (as with default LSM-Tree index implementation)
 * For the search, the process is similar, with the computation of the score:
 * <br>
 * parse the text with the configured analyzer, extract the array of strings (see above)
 * search for all the strings in the array, by storing the multiple results in a {@literal Map<String,List<RID>>} (as {@literal Map<keyword,results>})
 * browse all the results in the maps, by adding all of them to a final {@literal TreeMap<RID, AtomicInteger>} that represents the score, where the key is the record id
 * and the value is a counter that stores the score. At the beginning the score is 1. Every time a RID is already present in the score TreeMap, then the value
 * is incremented. In this way, the records that match a higher number of keywords will have a higher score. The score can start from 1 to Integer.MAX_INT.
 * the query result will be the TreeMap ordered by score, so if the query has a limit, only the first X items will be returned ordered by score desc
 */
public class LSMTreeFullTextIndex implements Index, IndexInternal {
  /**
   * The Lucene field name every stored token is analyzed under, whatever property it comes from. A field-aware analyzer
   * decides how to fold text by this name, so the query side normalizes a non-exact term under the same one (see
   * {@code FullTextQueryExecutor.normalizeText}) rather than under the query's own qualifier, or the two sides would fold
   * differently (issue #7000).
   */
  static final String ANALYZED_FIELD = "contents";

  /** Max query terms detailed in an EXPLAIN/PROFILE scoring breakdown (each costs one posting scan); beyond it the output is truncated. */
  private static final int MAX_EXPLAIN_TERMS = 64;

  /**
   * Max size of the text of one direct lookup ({@link #get}, which is what the SQL {@code CONTAINSTEXT} operator runs), counted
   * both as its whitespace-separated words and as the tokens the analyzer makes of them. A lookup on several properties or
   * conditions shares it among all of them. A longer text is refused rather than cut, which would silently drop matches.
   */
  static final int MAX_QUERY_TOKENS = 10_000;

  private final LSMTreeIndex          underlyingIndex;
  private final Analyzer              indexAnalyzer;
  private final Analyzer              queryAnalyzer;
  private final FullTextIndexMetadata ftMetadata;
  // The analyzer of each indexed property that has one of its own on a multi-property index (issue #12163), for its field-prefixed
  // postings and the queries qualified to it; null for a property analyzed by the analyzer of the index, null altogether when none
  // has one
  private final Analyzer[]            propertyAnalyzers;
  // What a query is parsed with: the analyzer of the property a clause is qualified to when it has one, the query analyzer otherwise
  private final Analyzer              parserAnalyzer;
  private       TypeIndex             typeIndex;

  /**
   * Factory handler for creating LSMTreeFullTextIndex instances.
   * Validates that the index is not unique and is defined on STRING properties.
   */
  public static class LSMTreeFullTextIndexFactoryHandler implements IndexFactoryHandler {
    /**
     * The checks of a full-text definition that need no data: not unique, STRING properties only (several are allowed, for a
     * multi-property index), no property named as the query parser's reserved default field. Run by the index builder once the key
     * types are known and before anything is built, so a definition the statement gets wrong reaches the caller as the
     * {@link IllegalArgumentException} it is rather than as the failure of a build (issue #12809), and again by the factory.
     *
     * @param propertyNames the indexed properties, or null when the index has none (a manual index)
     *
     * @throws IllegalArgumentException when the definition is refused
     */
    public static void checkDefinition(final boolean unique, final Type[] keyTypes, final List<String> propertyNames) {
      if (unique)
        throw new IllegalArgumentException("Full text index cannot be unique");
      for (final Type keyType : keyTypes)
        if (keyType != Type.STRING)
          throw new IllegalArgumentException("Full text index can only be defined on STRING properties, found: " + keyType);
      // A property whose name collides with the query parser's reserved default-field sentinel could not be told apart from an
      // unqualified term on a multi-property index: refused at creation rather than mis-scoring silently
      checkReservedPropertyNames(propertyNames);
    }

    @Override
    public IndexInternal create(final IndexBuilder builder) {
      checkDefinition(builder.isUnique(), builder.getKeyTypes(),
          builder.getMetadata() != null ? builder.getMetadata().propertyNames : null);

      // Get metadata if available. New full-text indexes default to BM25 similarity (issue #4687): when the user did not supply a
      // FullTextIndexMetadata, synthesize one carrying the BM25 defaults so freshly created indexes rank with BM25 out of the box.
      final FullTextIndexMetadata ftMetadata;
      if (builder.getMetadata() instanceof FullTextIndexMetadata m)
        ftMetadata = m;
      else {
        final IndexMetadata base = builder.getMetadata();
        ftMetadata = FullTextIndexMetadata.defaultBM25(base.typeName, base.propertyNames.toArray(new String[0]),
            base.associatedBucketId);
      }

      try {
        return new LSMTreeFullTextIndex(builder.getDatabase(), builder.getIndexName(), builder.getFilePath(),
            ComponentFile.MODE.READ_WRITE, builder.getPageSize(), builder.getNullStrategy(), ftMetadata);
      } catch (final AnalyzerNotInstantiableException e) {
        // the definition names a class that is no analyzer: the caller's to correct. Opening an index whose metadata names one is a
        // failure of the database instead, and keeps the IndexException
        throw new InvalidIndexDefinitionException(e.getMessage(), e);
      }
    }
  }

  /** The analyzer class a definition or a stored metadata names cannot be instantiated: absent, not a Lucene analyzer, or failing. */
  private static final class AnalyzerNotInstantiableException extends IndexException {
    AnalyzerNotInstantiableException(final String message, final Throwable cause) {
      super(message, cause);
    }
  }

  /**
   * Rejects any property whose name equals the query parser's reserved default-field sentinel: on a multi-property index such a
   * field could not be distinguished from an unqualified term and would mis-score silently. Enforced both at index creation and on
   * schema reload (a hand-edited/restored schema could otherwise reintroduce the collision).
   */
  public static void checkReservedPropertyNames(final List<String> propertyNames) {
    if (propertyNames != null)
      for (final String property : propertyNames)
        if (FullTextQueryExecutor.DEFAULT_FIELD.equals(property))
          throw new IllegalArgumentException(
              "Property name '" + property + "' is reserved for full-text indexes; please rename the property");
  }

  /**
   * Called at load time. The Full Text index is just a wrapper of an LSMTree Index.
   */
  public LSMTreeFullTextIndex(final LSMTreeIndex index) {
    this(index, null);
  }

  /**
   * Called at load time with optional metadata. The Full Text index is just a wrapper of an LSMTree Index.
   */
  public LSMTreeFullTextIndex(final LSMTreeIndex index, final FullTextIndexMetadata metadata) {
    this.underlyingIndex = index;
    this.ftMetadata = metadata;
    this.indexAnalyzer = createAnalyzer(metadata, true);
    this.queryAnalyzer = createAnalyzer(metadata, false);
    this.propertyAnalyzers = createPropertyAnalyzers(metadata);
    this.parserAnalyzer = createParserAnalyzer(metadata, propertyAnalyzers, queryAnalyzer);
    bindLengthRule(metadata, indexAnalyzer);
    if (metadata != null && metadata.isBM25()) {
      index.setStoreTermFrequency(true);
      // Warn at open time (not only when the first query triggers it) so operators can pre-warm before serving traffic: a BM25
      // index whose persisted counters are not trustworthy will do a full type scan (under a short lock) on its first query.
      if (!metadata.isCountersValid())
        LogManager.instance().log(this, Level.WARNING,
            "BM25 full-text index '%s' opened with no valid corpus counters; the first query will run a full type scan. "
                + "Pre-warm with REBUILD INDEX <name> WITH statsOnly = true before serving traffic to avoid a first-query stall.",
            null, index.getName());
    }
  }

  /**
   * Creation time with metadata.
   */
  public LSMTreeFullTextIndex(final DatabaseInternal database, final String name, final String filePath,
      final ComponentFile.MODE mode, final int pageSize, final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy,
      final FullTextIndexMetadata metadata) {
    this.ftMetadata = metadata;
    this.indexAnalyzer = createAnalyzer(metadata, true);
    this.queryAnalyzer = createAnalyzer(metadata, false);
    this.propertyAnalyzers = createPropertyAnalyzers(metadata);
    this.parserAnalyzer = createParserAnalyzer(metadata, propertyAnalyzers, queryAnalyzer);
    bindLengthRule(metadata, indexAnalyzer);
    underlyingIndex = new LSMTreeIndex(database, name, false, filePath, mode, new Type[] { Type.STRING }, pageSize, nullStrategy);
    if (metadata != null && metadata.isBM25()) {
      underlyingIndex.setStoreTermFrequency(true);
      // A brand-new index starts empty: the corpus counters are trivially valid (0 docs, 0 tokens). The once-per-session check of
      // them against the live data stays armed, as on every node that loads the index: consumed here, the node that created the
      // index was the one node of a cluster whose counters never met the live count, and a drift of them was never repaired there
      // while the replicas, which load the index from the schema, repaired theirs at their first search (issue #12367)
      if (!metadata.isCountersValid()) {
        metadata.setCounters(0L, 0L);
        metadata.armStaleCheck();
      }
    }
  }

  /**
   * Loading time from file.
   */
  public LSMTreeFullTextIndex(final DatabaseInternal database, final String name, final String filePath, final int fileId,
      final ComponentFile.MODE mode, final int pageSize, final int version) {
    try {
      underlyingIndex = new LSMTreeIndex(database, name, false, filePath, fileId, mode, pageSize, version);
    } catch (final IOException e) {
      throw new IndexException("Cannot create search engine (error=" + e + ")", e);
    }
    // When loading from file, metadata will be set later via setMetadata()
    this.ftMetadata = null;
    this.indexAnalyzer = new StandardAnalyzer();
    this.queryAnalyzer = new StandardAnalyzer();
    this.propertyAnalyzers = null;
    this.parserAnalyzer = queryAnalyzer;
  }

  /**
   * Hands the shared metadata what the lengths its counters add up are measured with: the behaviour of the analyzer this index
   * writes with and of the rule every writer uses, over a fixed corpus. The metadata lives in the schema package, which cannot see
   * this one, so the index that owns both says it. Every bucket index of the logical index binds the same value.
   */
  private static void bindLengthRule(final FullTextIndexMetadata metadata, final Analyzer indexAnalyzer) {
    if (metadata != null)
      metadata.bindLengthRule(FullTextLengthSignature.of(indexAnalyzer));
  }

  @Override
  public void updateTypeName(final String newTypeName) {
    underlyingIndex.updateTypeName(newTypeName);
  }

  public DatabaseInternal getDatabase() {
    return underlyingIndex.getMutableIndex().getDatabase();
  }

  @Override
  public IndexCursor get(final Object[] keys) {
    return get(keys, -1);
  }

  /**
   * Decomposes a POSITIONAL key into one single-text query per constrained property PER CONDITION, or answers
   * {@code null} when the key is not positional and must keep its historical "text to find anywhere" meaning.
   * <p>
   * A multi-property full-text index stores each token twice - once qualified as {@code field:token} and once unprefixed
   * (see {@link #put}) - so a per-property lookup is exact rather than a filter over a superset. Before issue #6414 nothing
   * could ask for one: {@code get()} read {@code keys[0]} and ignored the rest, so
   * {@code WHERE title CONTAINSTEXT 'java' AND content CONTAINSTEXT 'zzz'} was answered by the first condition alone with
   * the second silently dropped, and a condition on a single property could not use the index at all.
   * <p>
   * On a multi-property index each entry is a {@link PropertyValue}: the property's stored name and the whole value, which
   * reaches the analyzer of that property as one unit, as {@link #put} analyzed the stored value. Splitting it on whitespace
   * first turned {@code New York} under a {@code KeywordAnalyzer} into two lookups for tokens the index never stored (issue
   * #12163).
   * <p>
   * A slot holding a {@code List} - two or more {@code CONTAINSTEXT} conditions claimed for the same property - expands
   * into one entry PER ELEMENT rather than one entry for the whole property, so {@code intersectPerProperty} ANDs them
   * exactly as it already ANDs conditions on different properties (issue #6427). This is also what lets a
   * SINGLE-property index take this path: without a list in a one-property key there is nothing to intersect, and the
   * key keeps meaning "one query text, its words OR-ed by the historical coordination scoring" - which is why the
   * property-count guard alone is not enough to decide whether this is a positional key any more. A single-property
   * index never field-qualifies its tokens ({@link #put}, {@code getPropertyCount() == 1} branch), so entries built from
   * a one-property key are left unqualified too.
   *
   * @param propertyNames the indexed property names, in index order
   * @param keys          the lookup key
   *
   * @return one single-element key per constrained property per condition, or {@code null} if {@code keys} is not a
   * positional key
   */
  static List<Object[]> splitPositionalKey(final List<String> propertyNames, final Object[] keys) {
    if (propertyNames == null || keys == null || keys.length != propertyNames.size())
      return null;

    final boolean multiProperty = propertyNames.size() > 1;

    boolean positional = multiProperty;
    if (!positional)
      for (final Object key : keys)
        if (key instanceof Collection) {
          positional = true;
          break;
        }

    if (!positional)
      // Single property, single text: keep the historical "anywhere" meaning untouched.
      return null;

    final List<Object[]> result = new ArrayList<>(keys.length);
    for (int i = 0; i < keys.length; i++) {
      if (keys[i] == null)
        continue;
      final String property = propertyNames.get(i);
      if (keys[i] instanceof Collection<?> values) {
        for (final Object value : values) {
          if (value == null)
            continue;
          result.add(new Object[] { multiProperty ? new PropertyValue(property, value.toString()) : value.toString() });
        }
      } else {
        result.add(new Object[] { multiProperty ? new PropertyValue(property, keys[i].toString()) : keys[i].toString() });
      }
    }
    return result;
  }

  /**
   * The postings {@link #get(Object[])} looks up for {@code keys}, as stored keys: a document matches when it has at least one of every
   * set.
   */
  List<Set<Object>> lookupPostings(final Object[] keys) {
    final List<Object[]> perProperty = splitPositionalKey(getPropertyNames(), keys);
    final LookupBudget budget = new LookupBudget();
    if (perProperty == null)
      return List.of(storedPostings(keys, budget));
    final List<Set<Object>> postings = new ArrayList<>(perProperty.size());
    for (final Object[] key : perProperty)
      postings.add(storedPostings(key, budget));
    return postings;
  }

  private Set<Object> storedPostings(final Object[] keys, final LookupBudget budget) {
    final Set<Object> postings = new HashSet<>();
    for (final String posting : getSimpleQueryTokenBoosts(keys, budget).keySet())
      postings.add(storedPosting(posting));
    return postings;
  }

  /** The key the index holds for a posting: a property with {@code COLLATE CI} folds its case. */
  Object storedPosting(final Object posting) {
    return underlyingIndex.convertLookupKeys(new Object[] { posting })[0];
  }

  /**
   * One property's value of a positional key over a multi-property index (see {@link #splitPositionalKey}): looked up in that
   * property's qualified postings, analyzed whole. A colon in the value is literal text, as in any value: {@code jira:1234}
   * under {@code title} is analyzed into the tokens the document really stored (issue #6382's rule, unchanged).
   *
   * @param property the property's name as the index stores it, the prefix of its qualified postings
   * @param value    the text to find in the property
   */
  record PropertyValue(String property, String value) {
    @Override
    public String toString() {
      return property + ":" + value;
    }
  }

  /**
   * Answers the documents that satisfy EVERY per-property query, scores summed. The conjunction is what makes a positional
   * key a faithful translation of the {@code AND} that produced it; within one property the terms keep the existing
   * disjunctive coordination scoring.
   * <p>
   * One implementation, called from here for a bucket-local lookup and from {@link FullTextSearch#searchSimple} for the
   * type-wide BM25 one. Two copies of a full-text rule is exactly what issue #6382 came from, so this one is shared rather
   * than written twice (issue #6414).
   *
   * @param perProperty one single-element key per constrained property, as {@link #splitPositionalKey} returns
   * @param lookup      answers one property's key; the caller decides whether that is bucket-local or type-wide
   * @param guard       checked between two lookups and while their answers are combined, so a statement past its deadline stops
   *                    here rather than after the last property
   */
  static Map<RID, Float> intersectPerProperty(final List<Object[]> perProperty,
      final Function<Object[], IndexCursor> lookup, final WorkGuard guard) {
    Map<RID, Float> intersection = null;
    for (final Object[] key : perProperty) {
      guard.check();
      final Map<RID, Float> matches = new HashMap<>();
      try (final IndexCursor cursor = lookup.apply(key)) {
        int ticks = 0;
        while (cursor.hasNext()) {
          guard.checkPeriodically(++ticks);
          // merge, not put: a cursor answers one entry per document today, and summing is the answer that stays right if
          // one ever answers the same document twice.
          matches.merge(canonicalRID(cursor.next().getIdentity()), cursor.getFloatScore(), Float::sum);
        }
      }

      if (intersection == null)
        intersection = matches;
      else {
        guard.check();
        intersection.keySet().retainAll(matches.keySet());
        int ticks = 0;
        for (final Map.Entry<RID, Float> e : intersection.entrySet()) {
          guard.checkPeriodically(++ticks);
          e.setValue(e.getValue() + matches.get(e.getKey()));
        }
      }

      if (intersection.isEmpty())
        break;
    }

    return intersection == null ? Map.of() : intersection;
  }

  /**
   * Builds the most-relevant-first cursor over an already scored document set, RID as a stable tiebreaker so equal-scored
   * documents come back in a deterministic order.
   */
  static IndexCursor rankedCursor(final Map<RID, Float> scores, final Object[] keys, final int limit, final WorkGuard guard) {
    if (scores == null || scores.isEmpty())
      return new TempIndexCursor(List.of());

    final ArrayList<IndexCursorEntry> list = new ArrayList<>(scores.size());
    int ticks = 0;
    for (final Map.Entry<RID, Float> e : scores.entrySet()) {
      guard.checkPeriodically(++ticks);
      list.add(new IndexCursorEntry(keys, e.getKey(), e.getValue()));
    }

    if (list.size() > 1) {
      guard.check();
      list.sort((o1, o2) -> {
        final int cmp = Float.compare(o2.floatScore, o1.floatScore);
        return cmp != 0 ? cmp : o1.record.getIdentity().compareTo(o2.record.getIdentity());
      });
    }

    return new TempIndexCursor(limit > -1 && list.size() > limit ? list.subList(0, limit) : list);
  }

  /**
   * Searches the index for the given query text.
   * The query text is parsed into terms, analyzed, and then matched against the index.
   * Results are scored based on the number of matching terms (coordination factor).
   * <p>
   * On a multi-property index the key is POSITIONAL: {@code keys[i]} is the text to find in the i-th indexed property, and a
   * {@code null} slot leaves that property unconstrained. See {@link #splitPositionalKey}. A one-element key keeps the
   * historical meaning - text to find in any indexed property - so nothing that passed a single query string changes.
   *
   * @param keys  The query arguments. keys[0] is expected to be the query string.
   * @param limit The maximum number of results to return. -1 for no limit.
   * @return An IndexCursor containing the matching results, sorted by score descending.
   */
  @Override
  public IndexCursor get(final Object[] keys, final int limit) {
    // No command context on the direct path: the guard stops a terminated statement (issue #9894)
    return get(keys, limit, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #get(Object[], int)} stopping through {@code guard} - checked while the postings of every word of the key are read and
   * the matches ranked - when the statement it runs for is terminated or past its deadline. The whole lookup happens before its
   * first entry is returned, so no check between the rows of the statement reaches it.
   * <p>
   * A word the key repeats is looked up once and counts as many times, so it adds to the score of a match what it always did.
   */
  public IndexCursor get(final Object[] keys, final int limit, final WorkGuard guard) {
    guard.check();
    final List<Object[]> perProperty = splitPositionalKey(getPropertyNames(), keys);
    if (perProperty != null) {
      // The size of all the texts together is checked before the first is looked up: the intersection stops at the first empty
      // answer, and whether a lookup is refused must not depend on the records
      final LookupBudget budget = new LookupBudget();
      for (final Object[] key : perProperty)
        getSimpleQueryTokenBoosts(key, budget);
      return rankedCursor(intersectPerProperty(perProperty, key -> get(key, -1, guard), guard), keys, limit, guard);
    }

    if (underlyingIndex.isStoreTermFrequency())
      return getBM25(keys, limit, guard);

    final HashMap<RID, AtomicInteger> scoreMap = new HashMap<>();

    // Parse query text to handle field-specific terms (field:term), keeping each stored key once with the number of times the
    // query asks for it
    final Map<String, int[]> lookups = new LinkedHashMap<>();
    final LookupBudget budget = new LookupBudget();
    for (final QueryTerm term : queryTerms(keys, budget)) {
      // Analyze the term value, with the property's own analyzer when the term is qualified to one that has it (issue #12163)
      final List<String> keywords = analyzeQueryTerm(term, budget);

      for (final String k : keywords) {
        // A field-specific search looks up the prefixed token; an unqualified one the unprefixed token, under the key it is
        // stored with (issue #12162)
        final String storedKey = term.fieldName != null ? term.fieldName + ":" + k : FullTextKeys.unqualifiedKey(getPropertyNames(), k);
        lookups.computeIfAbsent(storedKey, key -> new int[1])[0]++;
      }
    }

    int ticks = 0;
    for (final Map.Entry<String, int[]> lookup : lookups.entrySet()) {
      guard.check();
      final int repeats = lookup.getValue()[0];
      try (final IndexCursor rids = underlyingIndex.get(new String[] { lookup.getKey() })) {
        while (rids.hasNext()) {
          guard.checkPeriodically(++ticks);
          final RID rid = rids.next().getIdentity();

          // Accumulate score for this RID based on term frequency in the query
          final AtomicInteger score = scoreMap.get(rid);
          if (score == null)
            scoreMap.put(rid, new AtomicInteger(repeats));
          else
            score.addAndGet(repeats);
        }
      }
    }

    final int maxElements = limit > -1 ? limit : scoreMap.size();

    final ArrayList<IndexCursorEntry> list = new ArrayList<>(maxElements);
    ticks = 0;
    for (final Map.Entry<RID, AtomicInteger> entry : scoreMap.entrySet()) {
      guard.checkPeriodically(++ticks);
      list.add(new IndexCursorEntry(keys, entry.getKey(), entry.getValue().get()));
    }

    // Most-relevant first (descending coordination score), RID as a stable tiebreaker so the order is deterministic. Matches the
    // BM25 path; the previous ascending sort returned the least-relevant documents first.
    if (list.size() > 1) {
      guard.check();
      list.sort((o1, o2) -> {
        final int cmp = Integer.compare(o2.score, o1.score);
        if (cmp != 0)
          return cmp;
        return o1.record.getIdentity().compareTo(o2.record.getIdentity());
      });
    }

    if (limit > -1 && list.size() > limit)
      return new TempIndexCursor(list.subList(0, limit));

    return new TempIndexCursor(list);
  }

  /**
   * Shared BM25 scoring core used by both the direct ({@link #get}) and the Lucene-syntax ({@link FullTextQueryExecutor}) paths,
   * so the formula, parameters and corpus statistics can never diverge between them.
   * <p>
   * When {@code candidates} is non-null only those documents are scored: a single streaming pass counts the document frequency
   * and collects just the candidate postings (bounded by the candidate set), then the BM25 contribution is applied once the IDF
   * is known. When {@code candidates} is null every matching document is scored, which needs two passes (count df, then
   * accumulate) to avoid materializing the whole posting list.
   * <p>
   * DESIGN (deliberate, not a TODO): the no-candidate path streams each token's posting list twice (count df, then accumulate)
   * rather than materializing it once and deriving df from the list. This is a memory-vs-I/O trade-off resolved in favour of
   * bounded peak memory, per the project's low-GC priority: a single-pass-materialize would hold one common term's entire posting
   * list (df {@link FullTextPostingRID} objects) <i>simultaneously</i> with the growing score map - roughly doubling peak memory
   * for a high-frequency term - whereas the streaming df pass keeps only the score map live. The cost is 2*T posting scans for a
   * T-term query. This path is the direct {@code index.get(query)} API only; the primary SQL {@code SEARCH_INDEX} entry point is
   * candidate-based and already single-pass, so prefer it for large unconstrained queries. The clean way to get single-pass
   * <i>without</i> the memory hit is a per-key entry count at the LSM layer (the compacted index already keeps page-level counts
   * in its root); that is a larger storage-layer change tracked separately.
   *
   * @param tokenBoosts scoring tokens (stored-key form) mapped to their effective boost
   * @param candidates  documents to score, or {@code null} to score every matching document
   */
  private Map<RID, double[]> computeBM25Scores(final Map<String, Float> tokenBoosts, final Set<RID> candidates,
      final WorkGuard guard) {
    return computeBM25Scores(tokenBoosts, candidates, null, guard);
  }

  /**
   * Scores this bucket's candidates with either bucket-local statistics ({@code scoringContext == null}) or one type-wide
   * context supplied by {@link FullTextSearch}. The latter keeps scores comparable when a logical type spans several buckets.
   * <p>
   * {@code guard} is checked every 1024 postings read or candidates seeded: scoring a broad query walks every posting of
   * every scoring token, and a statement terminated or past its deadline has to stop inside that walk (issue #9894).
   */
  private Map<RID, double[]> computeBM25Scores(final Map<String, Float> tokenBoosts, final Set<RID> candidates,
      final BM25ScoringContext scoringContext, final WorkGuard guard) {
    // Once per bucket on entry, then every 1024 postings: a bucket's walk can be shorter than the interval
    guard.check();
    int ticks = 0;
    ensureCounters();
    final long totalDocs = scoringContext != null ? scoringContext.totalDocs() : resolveTotalDocs();
    final boolean wholeCorpus = scoringContext != null || isCorpusReadable();
    final double avgdl = scoringContext != null ? scoringContext.avgDocLength() : wholeCorpus ? resolveAvgDocLength() : 1.0;
    final double k1 = ftMetadata.getBm25K1();
    final double b = scoringContext != null ? scoringContext.b() : resolveLengthNormalization(wholeCorpus);

    // Accumulate in a per-RID double[1] cell rather than a boxed Double: a document matched by T query terms is updated T times,
    // and Map.merge(..., Double::sum) would box on every one of those updates. The cell is allocated once per unique document
    // (same as a Double key would be) and then accumulated as a primitive. The score is narrowed to float when the cursor entry
    // is built. Reading is via getScore() below.
    final Map<RID, double[]> scoreMap = candidates != null ? new HashMap<>(candidates.size()) : new HashMap<>();
    if (candidates != null)
      for (final RID c : candidates) {
        guard.checkPeriodically(++ticks);
        scoreMap.put(c, new double[1]);
      }

    for (final Map.Entry<String, Float> e : tokenBoosts.entrySet()) {
      // Fresh single-element lookup key per token: it is handed to underlyingIndex.get(), and allocating it here (rather than
      // reusing one array) keeps this correct even if that lookup ever became lazy/async and retained the array - the few small
      // arrays per query are negligible GC.
      final String[] storedKey = new String[] { e.getKey() };
      final float boost = e.getValue();

      if (candidates != null) {
        // The postings of the token as primitive arrays: no object per posting and no RID deserialized per
        // posting. A scoring token of a query with a tenant filter matches a third of the corpus, and every
        // one of those postings was an object the query allocated, deserialized and threw away (issue #13100).
        // For a leaf-index query the document frequency is counted here; for a type-wide query, FullTextSearch
        // already counted df across every bucket and supplied it in the scoring context.
        long df = scoringContext != null ? scoringContext.documentFrequency(e.getKey()) : 0L;
        final LSMTreeIndexPostings postings = underlyingIndex.getPostings(storedKey);
        final int postingCount = postings.size();
        if (scoringContext == null)
          df = postingCount;
        if (df == 0L)
          continue;
        final double idf = BM25Scorer.idf(totalDocs, df);
        final int[] postingBuckets = postings.bucketIds();
        final long[] postingPositions = postings.positions();
        final int[] postingTermFrequencies = postings.termFrequencies();
        final int[] postingDocumentLengths = postings.documentLengths();
        for (int i = 0; i < postingCount; ++i) {
          guard.checkPeriodically(++ticks);
          final double[] cell = scoreMap.get(new RID(postingBuckets[i], postingPositions[i]));
          if (cell == null)
            // Not a candidate: the posting is not scored
            continue;
          cell[0] += BM25Scorer.termScore(idf, postingTermFrequencies[i], postingDocumentLengths[i], avgdl, k1, b) * boost;
        }
      } else {
        // No candidate filter: a leaf-index query counts df locally with a streaming first pass. A type-wide coordinator has
        // already counted global df, so it goes straight to the scoring pass over this bucket.
        long df = scoringContext != null ? scoringContext.documentFrequency(e.getKey()) : 0L;
        if (scoringContext == null) {
          try (final IndexCursor dfCursor = underlyingIndex.get(storedKey)) {
            while (dfCursor.hasNext()) {
              guard.checkPeriodically(++ticks);
              if (dfCursor.next().getIdentity().getBucketId() >= 0) // skip deletion markers
                ++df;
            }
          }
        }
        if (df == 0L)
          continue;
        final double idf = BM25Scorer.idf(totalDocs, df);
        try (final IndexCursor scoreCursor = underlyingIndex.get(storedKey)) {
          while (scoreCursor.hasNext()) {
            guard.checkPeriodically(++ticks);
            final Identifiable id = scoreCursor.next();
            if (id instanceof FullTextPostingRID s)
              scoreMap.computeIfAbsent(s.getIdentity(), k -> new double[1])[0] +=
                  BM25Scorer.termScore(idf, s.getTf(), s.getDocLength(), avgdl, k1, b) * boost;
          }
        }
      }
    }
    return scoreMap;
  }

  /**
   * BM25 scoring path for the direct {@link #get} lookup. Builds the scoring tokens from the query and delegates to
   * {@link #computeBM25Scores}.
   * <p>
   * Query syntax here is limited: {@link #parseQueryTerms} only understands whitespace-separated terms and {@code field:value}.
   * It does NOT support the Lucene query syntax - caret boosts ({@code term^3}), boolean operators, phrases, or wildcards - which
   * the SQL {@code SEARCH_INDEX(...)} entry point handles via the full Lucene parser. A {@code term^3} reaching here is passed to
   * the analyzer as literal text: the StandardAnalyzer tokenizes around the caret into {@code [term, 3]}, so it matches on
   * {@code term} but the {@code ^3} is silently ignored rather than applied as a boost. Use {@code SEARCH_INDEX} for the full
   * query syntax; this direct path is for simple term lookups.
   * <p>
   * This simple-token semantics is INTENTIONAL, not a deficiency: the direct {@code get()} path also backs the SQL
   * {@code CONTAINSTEXT} operator, whose argument is literal text to find - not a query language. Routing {@code get()} through the
   * Lucene parser would make {@code label CONTAINSTEXT 'a-b'} or {@code 'foo AND bar'} interpret {@code -}/{@code AND} as
   * operators (wrong); throwing on such characters would reject legitimate literal text. So {@code get()} stays token-based and
   * {@code SEARCH_INDEX} is the deliberate home for Lucene syntax.
   * <p>
   * PERFORMANCE: this path scores every matching document with no candidate set, so {@link #computeBM25Scores} streams each
   * token's posting list twice (count df, then accumulate) - {@code 2*T} posting scans for a {@code T}-term query. The SQL
   * {@code SEARCH_INDEX} path is single-pass; prefer it for large or many-term queries.
   */
  private IndexCursor getBM25(final Object[] keys, final int limit, final WorkGuard guard) {
    final Map<String, Float> tokenBoosts = getSimpleQueryTokenBoosts(keys);

    // The no-candidate path streams each token's postings twice (df + accumulate). Log at FINE for a multi-term query so an
    // operator debugging a slow direct get() can see it doing 2*T scans and switch to SEARCH_INDEX. FINE keeps normal runs quiet.
    if (tokenBoosts.size() > 1)
      LogManager.instance().log(this, Level.FINE,
          "Full-text get() scoring %d terms on index '%s' with two posting scans each; use SEARCH_INDEX(...) for a single-pass scan.",
          null, tokenBoosts.size(), getName());

    return buildScoredCursor(computeBM25Scores(tokenBoosts, null, guard), keys, limit, guard);
  }

  /**
   * Analyzes the direct {@link #get} query into stored-key tokens without applying Lucene query syntax. Package-private so the
   * logical {@link TypeIndex} can score the same literal query with type-wide statistics across all bucket indexes.
   */
  Map<String, Float> getSimpleQueryTokenBoosts(final Object[] keys) {
    return getSimpleQueryTokenBoosts(keys, new LookupBudget());
  }

  /** {@link #getSimpleQueryTokenBoosts(Object[])} for one of the several keys of a lookup, which share {@code budget}. */
  Map<String, Float> getSimpleQueryTokenBoosts(final Object[] keys, final LookupBudget budget) {
    final String queryText = keys.length > 0 && keys[0] != null ? keys[0].toString() : "";
    // The direct path does not parse Lucene syntax; a caret boost here is silently treated as part of the token and matches
    // nothing. Log at FINE so this surfaces when debugging an unexpected empty result, without spamming normal queries.
    if (queryText.indexOf('^') >= 0)
      LogManager.instance().log(this, Level.FINE,
          "Full-text get() query '%s' contains a caret; the direct lookup path does not support Lucene syntax (caret/boolean/"
              + "phrase/wildcard) - use SEARCH_INDEX(...) for that.", null, queryText);
    final List<QueryTerm> queryTerms = queryTerms(keys, budget);

    // Build the scoring tokens (stored-key form) with their field boost, then delegate to the shared scorer. No candidate set:
    // every matching document is scored.
    final Map<String, Float> tokenBoosts = new HashMap<>();
    for (final QueryTerm term : queryTerms) {
      final float boost = term.fieldName != null ? ftMetadata.getFieldBoost(term.fieldName) : 1.0f;
      for (final String k : analyzeQueryTerm(term, budget)) {
        final String storedKey = term.fieldName != null ? term.fieldName + ":" + k : FullTextKeys.unqualifiedKey(getPropertyNames(), k);
        tokenBoosts.merge(storedKey, boost, Math::max);
      }
    }
    return tokenBoosts;
  }

  /**
   * Strips the internal {@link FullTextPostingRID} subtype off a posting RID so the public cursor - and therefore the {@code @rid}
   * that reaches query results - exposes the canonical record identity ({@code #bucket:offset}). The tf/docLength carried by the
   * subtype are an internal BM25 scoring detail, already consumed to compute the score by the time a result cursor is built, and
   * its {@code toString()} would otherwise leak {@code {tf=..,docLength=..}} into the externally visible RID (issue #4731). A RID
   * that is not a posting subtype is returned unchanged. Matches the class's "only the full-text index interprets them" intent.
   */
  private static RID canonicalRID(final RID rid) {
    return rid instanceof final FullTextPostingRID posting ? new DatabaseRID(posting.getBoundDatabase(), posting) : rid;
  }

  /**
   * Ranks the scored documents most-relevant-first (descending score, RID as a stable tiebreaker so equal-scored documents have a
   * deterministic order) and returns a cursor over the (optionally limited) result. When a {@code limit} smaller than the result
   * set is requested it selects the top-K with a bounded min-heap (O(N log K)) instead of fully sorting the whole set
   * (O(N log N)) - a meaningful win for the common {@code ORDER BY $score DESC LIMIT k} shape over a large candidate set.
   */
  private IndexCursor buildScoredCursor(final Map<RID, double[]> scoreMap, final Object[] keys, final int limit,
      final WorkGuard guard) {
    final Comparator<IndexCursorEntry> bestFirst = (o1, o2) -> {
      final int cmp = Float.compare(o2.floatScore, o1.floatScore);
      if (cmp != 0)
        return cmp;
      return o1.record.getIdentity().compareTo(o2.record.getIdentity());
    };

    final int size = scoreMap.size();
    if (limit > -1 && limit < size) {
      // Bounded min-heap whose head is the WORST kept entry (reversed comparator), so we can evict it when a better one arrives.
      final PriorityQueue<IndexCursorEntry> heap = new PriorityQueue<>(limit, bestFirst.reversed());
      int ticks = 0;
      for (final Map.Entry<RID, double[]> e : scoreMap.entrySet()) {
        guard.checkPeriodically(++ticks);
        final IndexCursorEntry entry = new IndexCursorEntry(keys, canonicalRID(e.getKey()), (float) e.getValue()[0]);
        if (heap.size() < limit)
          heap.add(entry);
        else if (bestFirst.compare(entry, heap.peek()) < 0) {
          heap.poll();
          heap.add(entry);
        }
      }
      final IndexCursorEntry[] top = heap.toArray(new IndexCursorEntry[0]);
      Arrays.sort(top, bestFirst);
      return new TempIndexCursor(Arrays.asList(top));
    }

    final ArrayList<IndexCursorEntry> list = new ArrayList<>(size);
    int ticks = 0;
    for (final Map.Entry<RID, double[]> entry : scoreMap.entrySet()) {
      guard.checkPeriodically(++ticks);
      list.add(new IndexCursorEntry(keys, canonicalRID(entry.getKey()), (float) entry.getValue()[0]));
    }
    if (list.size() > 1) {
      guard.check();
      list.sort(bestFirst);
    }
    return new TempIndexCursor(list);
  }

  /**
   * Returns true when this index ranks with BM25 (i.e. it stores per-posting term frequency).
   */
  public boolean isBM25() {
    return underlyingIndex.isStoreTermFrequency();
  }

  /**
   * Scores a set of candidate documents (already matched by the boolean/structural part of a query) with BM25, summing the
   * contribution of every scoring token. Each token is looked up once to derive its document frequency (and therefore IDF); only
   * candidates are scored. Used by {@link FullTextQueryExecutor} so the SQL {@code SEARCH_INDEX} path ranks with BM25 while
   * preserving Lucene boolean/phrase/wildcard matching semantics.
   *
   * @param candidates  the documents that satisfy the query's matching logic
   * @param tokenBoosts the scoring tokens (stored-key form) mapped to their field boost
   * @param keys        the original query keys (carried into the result entries)
   * @param limit       maximum number of results (-1 for unlimited)
   */
  public IndexCursor scoreCandidatesBM25(final Set<RID> candidates, final Map<String, Float> tokenBoosts, final Object[] keys,
      final int limit) {
    return scoreCandidatesBM25(candidates, tokenBoosts, keys, limit, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #scoreCandidatesBM25(Set, Map, Object[], int)} stopping through {@code guard} when the statement it runs for is
   * terminated or past its deadline (issue #9894).
   */
  public IndexCursor scoreCandidatesBM25(final Set<RID> candidates, final Map<String, Float> tokenBoosts, final Object[] keys,
      final int limit, final WorkGuard guard) {
    return buildScoredCursor(computeBM25Scores(tokenBoosts, candidates, guard), keys, limit, guard);
  }

  /**
   * Scores this bucket with corpus statistics already aggregated by {@link FullTextSearch}. A null candidate set means every
   * posting matching the scoring tokens is eligible, which is the direct TypeIndex.get() path.
   */
  IndexCursor scoreBM25WithContext(final Set<RID> candidates, final Map<String, Float> tokenBoosts, final Object[] keys,
      final int limit, final BM25ScoringContext scoringContext, final WorkGuard guard) {
    return buildScoredCursor(computeBM25Scores(tokenBoosts, candidates, scoringContext, guard), keys, limit, guard);
  }

  /**
   * Returns the raw postings for an already-resolved stored key (RID-only, no BM25 scoring and no re-analysis), used by
   * {@link FullTextQueryExecutor} to collect candidate documents cheaply before scoring them once via
   * {@link #scoreCandidatesBM25}. Going through {@link #get} here would run the full scoring pipeline only to discard the scores.
   * <p>
   * Package-private: it takes a pre-analyzed stored key and bypasses the analysis pipeline, so an unanalyzed input (e.g. mixed
   * case) would silently match nothing. Only {@link FullTextQueryExecutor} (same package) should call it.
   */
  IndexCursor getPostings(final String storedKey) {
    return underlyingIndex.get(new String[] { storedKey });
  }

  /**
   * The postings of an already-resolved stored key as primitive arrays sorted by RID, with their term frequency and document
   * length: what {@link #getPostings} answers, without an object per posting (issue #12458). Package-private for the same reason.
   */
  LSMTreeIndexPostings readPostings(final String storedKey) {
    return underlyingIndex.getPostings(new String[] { storedKey });
  }

  /**
   * Makes the shared type-wide counters trustworthy before a coordinator reads them.
   */
  void ensureTypeWideBM25Counters() {
    ensureCounters();
  }

  /**
   * The type-wide document count, inside a transaction including the documents it indexed or removed and has not committed yet: the
   * counters move only at commit, while the document frequencies count the transaction's postings, and an N below df turns the idf
   * negative (issue #14746).
   */
  long getTypeWideDocumentCount() {
    if (ftMetadata == null)
      return 0L;
    final FullTextCorpusDeltas pending = pendingCorpusDeltas();
    final long docs = ftMetadata.getTotalDocs();
    return pending != null ? Math.max(0L, docs + pending.pendingDocs(ftMetadata)) : docs;
  }

  double getTypeWideAverageDocumentLength() {
    return resolveAvgDocLength();
  }

  /**
   * The statistics {@link #computeBM25Scores} scores this bucket with when no type-wide context is handed to it: the bucket's own
   * document count and the given document frequencies, which a search of this bucket alone counts on its postings.
   */
  BM25ScoringContext bucketScoringContext(final Map<String, Long> documentFrequencies) {
    ensureCounters();
    final boolean wholeCorpus = isCorpusReadable();
    return new BM25ScoringContext(resolveTotalDocs(), wholeCorpus ? resolveAvgDocLength() : 1.0,
        resolveLengthNormalization(wholeCorpus), documentFrequencies);
  }

  /**
   * The BM25 length normalization parameter {@code b} a query is scored with: the configured one, or 0 (documents are not
   * normalized by length) for a user who may not read the whole corpus. The average length covers every bucket of the corpus and no
   * counter keeps the lengths of one bucket, so there is no average of the readable buckets to normalize by.
   *
   * @param wholeCorpus what {@link #isCorpusReadable()} answers, resolved once per query
   */
  float resolveLengthNormalization(final boolean wholeCorpus) {
    return wholeCorpus ? ftMetadata.getBm25B() : 0F;
  }

  /**
   * Builds the query-level BM25 scoring explanation surfaced by {@code EXPLAIN}/{@code PROFILE}: the similarity mode, the BM25
   * parameters (k1, b), the corpus statistics (N, avgdl) and, for each scoring token, its document frequency, IDF and applied
   * boost. This is the "why are the scores what they are" view; per-document contributions are intentionally not included since a
   * plan describes the query, not individual rows. A user who may not read the whole corpus is scored with no length normalization,
   * so {@code b} is 0 and there is no average length to report.
   *
   * @param tokenBoosts the scoring tokens (stored-key form) mapped to their field boost
   */
  public JSONObject explainScoring(final Map<String, Float> tokenBoosts) {
    final JSONObject json = new JSONObject();
    if (!isBM25()) {
      json.put("similarity", FullTextIndexMetadata.SIMILARITY_CLASSIC);
      return json;
    }

    ensureCounters();
    final long totalDocs = resolveTotalDocs();
    final boolean wholeCorpus = isCorpusReadable();
    json.put("similarity", FullTextIndexMetadata.SIMILARITY_BM25);
    json.put("k1", ftMetadata.getBm25K1());
    json.put("b", resolveLengthNormalization(wholeCorpus));
    json.put("totalDocs", totalDocs);
    if (wholeCorpus)
      json.put("avgDocLength", resolveAvgDocLength());
    // This leaf-index explanation is bucket-local. SQL EXPLAIN/PROFILE routes through FullTextSearch and reports type-wide
    // statistics; retain the local scope here for callers deliberately addressing a bucket index directly.
    final Bucket bucket = associatedBucket();
    if (bucket != null)
      json.put("bucket", bucket.getName());
    json.put("note", "bucket-level index statistics; use the logical TypeIndex for globally comparable BM25 scores");

    // One posting scan per scoring token to derive df. EXPLAIN/PROFILE is an interactive diagnostic, not a hot path, but cap the
    // number of explained terms so a pathological wildcard/fuzzy expansion (which can explode into thousands of tokens) cannot
    // turn an EXPLAIN into a very long scan; beyond the cap the explain reports "termsTruncated": true.
    final JSONArray terms = new JSONArray();
    int explained = 0;
    for (final Map.Entry<String, Float> e : tokenBoosts.entrySet()) {
      if (explained >= MAX_EXPLAIN_TERMS) {
        // Report both the flag and how many terms were omitted so a user debugging a complex query knows the breakdown is partial.
        json.put("termsTruncated", true);
        json.put("termsOmitted", tokenBoosts.size() - MAX_EXPLAIN_TERMS);
        json.put("termsShown", MAX_EXPLAIN_TERMS);
        break;
      }
      explained++;
      long df = 0;
      try (final IndexCursor postings = underlyingIndex.get(new String[] { e.getKey() })) {
        while (postings.hasNext()) {
          // Skip deletion markers (negative bucket id) so the explained df/idf matches what computeBM25Scores actually uses.
          if (postings.next().getIdentity().getBucketId() >= 0)
            ++df;
        }
      }
      terms.put(new JSONObject().put("term", e.getKey()).put("df", df).put("idf", BM25Scorer.idf(totalDocs, df))
          .put("boost", e.getValue()));
    }
    json.put("terms", terms);
    return json;
  }

  /**
   * Returns N for a bucket-level lookup. The logical {@link TypeIndex}/{@link FullTextSearch} path supplies type-wide N and df
   * through {@link BM25ScoringContext}; a caller deliberately addressing this leaf index instead keeps both values scoped to this
   * bucket. The shared type-wide counters still provide the average document length to a user who may read the whole corpus.
   */
  private long resolveTotalDocs() {
    final long count = associatedBucketCount();
    return count > 0 ? count : 1L;
  }

  /**
   * Returns the (type-wide) average document length used as the BM25 length normalizer, or 1.0 when no statistics are available
   * or the corpus is empty (no documents means no meaningful average; 1.0 makes the length-normalization term a no-op).
   */
  private double resolveAvgDocLength() {
    if (ftMetadata == null)
      return 1.0;
    final FullTextCorpusDeltas pending = pendingCorpusDeltas();
    if (pending == null)
      // A count with no length (every document analyzes to no token, or a pair torn by a clamp) averages 0.0, which the scorer
      // replaces with the neutral 1.0: answer what it normalizes by, so EXPLAIN does not report a divisor nothing uses
      return ftMetadata.getTotalDocs() > 0 ? BM25Scorer.lengthNormalizer(ftMetadata.avgDocLength()) : 1.0;

    // Inside a transaction the average is the one its commit leaves, as the document frequencies are (issue #14746)
    final long docs = ftMetadata.getTotalDocs() + pending.pendingDocs(ftMetadata);
    final long length = ftMetadata.getSumDocLength() + pending.pendingLength(ftMetadata);
    return docs > 0 ? BM25Scorer.lengthNormalizer((double) length / docs) : 1.0;
  }

  /**
   * What the transaction of this thread did to the corpus counters and has not committed, or null outside a transaction or when it
   * wrote no full-text index. Only while the transaction is BEGUN: from the publish of its pages the effect is in the counters.
   */
  private FullTextCorpusDeltas pendingCorpusDeltas() {
    final TransactionContext tx = underlyingIndex.getMutableIndex().getDatabase().getTransactionIfExists();
    return tx != null && tx.getStatus() == TransactionContext.STATUS.BEGUN ? FullTextCorpusDeltas.peek(tx) : null;
  }

  /**
   * Whether the user bound to this thread may read the bucket of this index. No bound user may, as for
   * {@link SecurityHelper#canAccessFile}.
   */
  boolean isBucketReadable() {
    return SecurityHelper.canAccessFile(underlyingIndex.getMutableIndex().getDatabase(), getAssociatedBucketId(),
        SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  /**
   * Whether the user bound to this thread may read every bucket the corpus counters count. The counters are a statistic of all of
   * them, so a user who may not is answered from the buckets it may read.
   */
  boolean isCorpusReadable() {
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    for (final Bucket bucket : corpusBuckets())
      if (!SecurityHelper.canAccessFile(db, bucket.getFileId(), SecurityDatabaseUser.ACCESS.READ_RECORD))
        return false;
    return true;
  }

  /** The documents of this index's own bucket, for a caller that counts only the buckets it may read. */
  long getBucketDocumentCount() {
    return associatedBucketCount();
  }

  /**
   * Returns the live record count of the bucket this index is associated with, or 0 when it cannot be resolved.
   */
  private long associatedBucketCount() {
    final Bucket bucket = associatedBucket();
    return bucket != null ? bucket.count() : 0L;
  }

  private Bucket associatedBucket() {
    try {
      return underlyingIndex.getMutableIndex().getDatabase().getSchema().getBucketById(getAssociatedBucketId());
    } catch (final Exception e) {
      // Should not happen for a bucket-level index; surface it (IDF then falls back to N=1) instead of failing silently.
      LogManager.instance().log(this, Level.WARNING, "Cannot resolve bucket %d for full-text index '%s'; BM25 will use N=1",
          e, getAssociatedBucketId(), getName());
      return null;
    }
  }

  /**
   * Lazily rebuilds the (type-wide) corpus counters when they are not trustworthy (e.g. a BM25 index reopened before the schema
   * carrying the counters was persisted, or an index that predates BM25 support). The {@code countersValid} flag is the
   * authority: when set the counters are used as-is. A recompute done here changes this node's counters only and marks the schema
   * dirty: it is written by the next schema save or by the close (so a repair is paid once, not on every restart), and the read/query
   * path never calls {@code saveConfiguration} itself. An explicit {@link #recomputeBM25Counters()} also advances the counters epoch
   * and is shipped to the other nodes of an HA cluster. The repair made here is not: on an HA follower the write is local, so the
   * follower and the leader hold different persisted counters until the next explicit recompute (an epoch bump) reaches the follower.
   */
  private void ensureCounters() {
    if (ftMetadata == null)
      return;
    // The counters are the index's own and count every document of the corpus, so checking them is the index's work and not the
    // caller's: the user bound to this thread may not read every bucket of the corpus, and what it is answered is decided apart
    // (see isCorpusReadable). Nothing here reaches the caller but the counters, which stay whole for everybody.
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(db.getDatabasePath());
    final SecurityDatabaseUser user = context != null ? context.getCurrentUser() : null;
    if (user == null) {
      validateCounters();
      return;
    }
    context.setCurrentUser(null);
    try {
      validateCounters();
    } finally {
      context.setCurrentUser(user);
    }
  }

  private void validateCounters() {
    if (!ftMetadata.isCountersValid()) {
      // Cold counters (pre-feature/unsaved index): rebuild so the caller scores with valid statistics. This is the ONLY place
      // that needs a lock - the counters themselves are AtomicLong (lock-free reads/updates everywhere else); the synchronized
      // block exists solely so concurrent first-queries (across the type's bucket indexes, which share this metadata) do not all
      // run the full type scan at once. Double-checked: the first thread rebuilds and marks the counters valid; the rest observe
      // that inside the lock and skip.
      synchronized (ftMetadata) {
        if (!ftMetadata.isCountersValid())
          computeCorpusCounters(false);
      }
      return;
    }
    // Persisted counters can lag the on-disk data (documents indexed after the last schema save). Once per session, validate them
    // with a cheap live document count and rebuild only if they actually disagree - so a clean restart with fresh counters pays
    // nothing, while a stale one self-heals on the first query. The CAS ensures only one thread runs this even though the
    // metadata is shared across the type's bucket indexes.
    if (ftMetadata.claimStaleCheck()) {
      final String typeName = corpusTypeName();
      if (typeName != null) {
        // Both sides count the same population, the one the rescan below reads (issue #10130): getTotalDocs() is the shared
        // counter accumulated by every bucket index of the logical index (they share this metadata instance), the sub types'
        // buckets included, and the live count is the record count of exactly those buckets. The logical TypeIndex search uses
        // this count for global IDF as well as avgdl; a direct bucket-level lookup uses resolveTotalDocs() instead.
        long liveCount = 0L;
        for (final Bucket bucket : corpusBuckets())
          liveCount += bucket.count();
        final long persisted = ftMetadata.getTotalDocs();
        // Read, not consumed: only the exact scan that repairs the pair disarms it, so a scan that fails or races a writer leaves the
        // proof armed, and persisted, for the next check (issue #10735)
        final boolean rescan = ftMetadata.isRescanRequired();
        // The count above vouches for the document count only. The sum of the lengths, which decides avgdl and so every score, depends
        // on the analyzer that measured it: a corpus whose record count is right and whose lengths are not is told by that (issue #10397)
        final boolean anotherAnalyzer = ftMetadata.isMeasuredWithAnotherAnalyzer();
        // The one place the sum can be read against the live data without analyzing anything: a corpus with no document holds no
        // token, so a sum left above zero (by a clamp, a crash, a hand edit) is wrong whatever the count says (issue #10606)
        final long persistedLength = ftMetadata.getSumDocLength();
        final boolean tokensWithoutDocuments = liveCount == 0L && persistedLength != 0L;
        if (liveCount != persisted || rescan || anotherAnalyzer || tokensWithoutDocuments) {
          // Surface the drift so operators can notice it (e.g. counters left inflated by a crash) without reading EXPLAIN.
          // Escalate to WARNING when the divergence is large (> 10% of the live count): small drift self-heals quietly here, but a
          // big gap usually signals a workload worth a scheduled REBUILD INDEX ... WITH statsOnly = true.
          final boolean large = liveCount > 0 && Math.abs(persisted - liveCount) * 10 > liveCount;
          // The message is an argument, not the format: an index name may contain a '%'
          if (anotherAnalyzer)
            LogManager.instance().log(this, Level.WARNING, "%s", null, analyzerDriftMessage(logicalIndexName(), typeName,
                ftMetadata.getMeasuredWith(), ftMetadata.getLengthSignature(), persisted, liveCount));
          else if (tokensWithoutDocuments && liveCount == persisted && !rescan)
            LogManager.instance().log(this, Level.WARNING, "%s", null,
                "BM25 corpus counters of full-text index '" + logicalIndexName() + "' on type '" + typeName + "' hold a sum of document "
                    + "lengths of " + persistedLength + " tokens for a corpus with no document; recomputing. To repair them on every node "
                    + "run: " + repairStatement(logicalIndexName()));
          else
            LogManager.instance().log(this, large ? Level.WARNING : Level.INFO, "%s", null,
                corpusDriftMessage(logicalIndexName(), typeName, persisted, liveCount, rescan));
          computeCorpusCounters(false);
        }
      }
    }
  }

  /**
   * The type that declares the logical index this bucket index belongs to. The corpus counters are the LOGICAL index's: the
   * bucket index of a sub type answers {@link #getTypeName()} with the sub type, whose records are only part of what the counters
   * hold (issue #10130).
   */
  private String corpusTypeName() {
    final TypeIndex logical = typeIndex;
    return logical != null ? logical.getTypeName() : getTypeName();
  }

  /**
   * The buckets whose documents the corpus counters count: one per bucket index of the logical index, the sub types' buckets
   * included, and no other. A sub type that did not inherit the index has no bucket index here, so nothing of it is counted,
   * by the writers or by the rescan. Without a logical index (a bucket index read before its wrapper is bound) the declaring
   * type's buckets, polymorphically.
   */
  private List<Bucket> corpusBuckets() {
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    final TypeIndex logical = typeIndex;
    final List<Bucket> buckets = new ArrayList<>();
    if (logical != null) {
      for (final IndexInternal bucketIndex : logical.getIndexesOnBuckets()) {
        final Bucket bucket = db.getSchema().getBucketByIdIfExists(bucketIndex.getAssociatedBucketId());
        if (bucket != null)
          buckets.add(bucket);
      }
    } else {
      final String typeName = getTypeName();
      if (typeName != null && db.getSchema().existsType(typeName))
        buckets.addAll(db.getSchema().getType(typeName).getBuckets(true));
    }
    return buckets;
  }

  /**
   * The warning of a drift check that found the corpus counters of a logical index off. It names the LOGICAL index, because a type
   * may carry several full-text indexes (one on {@code text}, one on {@code questions_text}) and the type name alone says neither
   * which one drifted nor which {@code REBUILD INDEX} repairs it, and it carries that statement, ready to run.
   */
  static String corpusDriftMessage(final String indexName, final String typeName, final long persisted, final long live,
      final boolean scanRacedWriters) {
    final String repair = repairStatement(indexName);
    if (persisted == live && scanRacedWriters)
      return "BM25 corpus counters of full-text index '" + indexName + "' on type '" + typeName + "' come from a scan that raced "
          + "concurrent writers (count=" + live + "); recomputing. To repair them on every node run: " + repair;
    return "BM25 corpus counters of full-text index '" + indexName + "' on type '" + typeName + "' diverged from live data "
        + "(persisted=" + persisted + ", live=" + live + "); recomputing. To repair them on every node run: " + repair;
  }

  /**
   * The warning of a drift check that found the lengths of the corpus counters measured with another analyzer than the one the index
   * now analyzes with: the document count can be right while every length is not. Carries the statement that repairs it on every node.
   */
  static String analyzerDriftMessage(final String indexName, final String typeName, final String measuredWith, final String current,
      final long persisted, final long live) {
    return "BM25 corpus counters of full-text index '" + indexName + "' on type '" + typeName + "' were measured with '" + measuredWith
        + "' and the index now analyzes with '" + current + "', so the document lengths they sum are not the current ones (documents: "
        + "persisted=" + persisted + ", live=" + live + "); recomputing."
        + " To repair them on every node run: " + repairStatement(indexName);
  }

  /** The statement that recomputes the counters of the logical index on every node, ready to run. */
  private static String repairStatement(final String indexName) {
    return "REBUILD INDEX `" + indexName + "` WITH statsOnly = true";
  }

  /**
   * The BM25 corpus counters of a full-text index as {@code schema:index:<name>} shows them, without running the drift check
   * that reading them through a query would: an operator can look at a drift before anything repairs it.
   *
   * @return the counters and the state of the drift check, or null when {@code index} is not a BM25 full-text index, or the user
   * bound to this thread may not read every bucket they count
   */
  public static Map<String, Object> describeCorpusCounters(final Index index) {
    final FullTextIndexMetadata metadata = metadataOf(index);
    if (metadata == null || !metadata.isBM25())
      return null;
    final Index bucketIndex = index instanceof final TypeIndex typeIndex ? typeIndex.getIndexesOnBuckets()[0] : index;
    if (bucketIndex instanceof final LSMTreeFullTextIndex ftIndex && !ftIndex.isCorpusReadable())
      return null;
    final Map<String, Object> result = new LinkedHashMap<>();
    // One pair, not two reads: no commit's delta is half applied in what is reported
    final long[] pair = metadata.getCountersPair();
    result.put("totalDocs", pair[0]);
    result.put("sumDocLength", pair[1]);
    result.put("avgDocLength", pair[0] > 0 ? (double) pair[1] / pair[0] : 1.0);
    result.put("countersValid", metadata.isCountersValid());
    result.put("measuredWith", metadata.getMeasuredWith());
    result.put("measuredWithCurrentAnalyzer", !metadata.isMeasuredWithAnotherAnalyzer());
    result.put("staleCheckDone", metadata.isStaleCheckDone());
    result.put("scans", metadata.getScans());
    result.put("epoch", metadata.getCountersEpoch());
    // Times a counter was driven below zero and floored there: each one is an arithmetic error that armed a rescan (issue #10606)
    result.put("clamps", metadata.getClamps());
    // Whether the pair is known to be wrong and the next search rescans it: persisted with it, so unlike the clamps above it still
    // says so after a restart (issue #10735)
    result.put("rescanRequired", metadata.isRescanRequired());
    return result;
  }

  /**
   * The counters a full-text index shares with its sibling bucket indexes, whether {@code index} is the logical one or one bucket's.
   *
   * @return the shared metadata, or null when {@code index} is not a full-text index
   */
  public static FullTextIndexMetadata metadataOf(final Index index) {
    if (index instanceof LSMTreeFullTextIndex ftIndex)
      return ftIndex.getFullTextMetadata();
    if (index instanceof TypeIndex typeIndex)
      for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
        if (bucketIndex instanceof LSMTreeFullTextIndex ftIndex && ftIndex.getFullTextMetadata() != null)
          return ftIndex.getFullTextMetadata();
    return null;
  }

  /**
   * Rescans the type and rebuilds the type-wide BM25 corpus counters (document count and total document length), then persists
   * them. Use it after a bulk import or to repair drifted counters.
   */
  public void recomputeBM25Counters() {
    computeCorpusCounters(true);
  }

  /**
   * Recomputes the BM25 corpus counters when this index ranks with BM25 (CLASSIC indexes keep no such statistics). Drives the
   * SQL {@code REBUILD INDEX <name> {statsOnly: true}} drift-repair path.
   */
  @Override
  public boolean recomputeStatistics() {
    if (!isBM25())
      return false;
    recomputeBM25Counters();
    return true;
  }

  /**
   * Scans the whole type and rebuilds the shared corpus counters used for global N and average document length. The counters are
   * type-wide because the {@link FullTextIndexMetadata} instance is shared by all bucket indexes; scanning a single bucket would
   * corrupt them. When {@code persist} is true the schema is saved so the counters survive a restart; the lazy read-path caller
   * passes false to avoid saving the schema during a query.
   */
  private void computeCorpusCounters(final boolean persist) {
    IndexMaintenanceReads.run(underlyingIndex.getMutableIndex().getDatabase(), () -> scanCorpusCounters(persist));
  }

  private void scanCorpusCounters(final boolean persist) {
    if (ftMetadata == null)
      return;
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    final String typeName = corpusTypeName();
    if (typeName == null)
      return;

    // Cold-start scan: only reached when the counters are not trustworthy (unsaved/pre-feature index). Logged because on a large
    // collection the first BM25 query that triggers it can be slow.
    LogManager.instance().log(this, Level.INFO, "Recomputing BM25 corpus statistics for type '%s' (full scan)", null, typeName);

    final DocumentIndexer indexer = db.getIndexer();
    // One reusable holder for the length the key consumer below adds up: a lambda cannot assign a local
    final long[] len = new long[1];
    long docs = 0L;
    long sumLen = 0L;
    // Writers keep bumping the shared counters while the scan runs: remember where they stood so the result is published as a delta
    final long docsAtStart = ftMetadata.getTotalDocs();
    final long lenAtStart = ftMetadata.getSumDocLength();
    final long mutationsAtStart = ftMetadata.getMutations();
    final boolean commitApplyingAtStart = ftMetadata.isCommitApplying();
    // The buckets the writers count, not the type's: the same population the drift check compares against (issue #10130)
    for (final Bucket bucket : corpusBuckets()) {
      final Iterator<Record> it = bucket.iterator();
      while (it.hasNext()) {
        final Record record = it.next();
        if (!(record instanceof Document doc))
          continue;
        // The keys the writers put, built by the same indexer: a BY ITEM property is read from its list, not as a property
        // called "tags by item" that no document has (issue #10209)
        len[0] = 0L;
        indexer.forEachIndexKey(this, doc, keys -> len[0] += documentLength(analyzeText(indexAnalyzer, keys)));
        ++docs;
        sumLen += len[0];
      }
    }

    // The scan reads this transaction's own uncommitted writes, whose effect the commit applies to the counters: leave them out
    // of the result, or they are counted twice (and counted at all if the transaction rolls back). Only while the transaction is
    // BEGUN: from the publish of its pages the effect is already in the counters, and what the scan reads is counted. A transaction
    // is confined to the thread that runs the scan, so its status cannot change while the scan reads it
    final TransactionContext tx = db.getTransaction();
    final FullTextCorpusDeltas pending = tx.getStatus() == TransactionContext.STATUS.BEGUN ? FullTextCorpusDeltas.peek(tx) : null;
    if (pending != null) {
      docs -= pending.pendingDocs(ftMetadata);
      sumLen -= pending.pendingLength(ftMetadata);
    }

    final long scannedDocs = docs;
    final long scannedLen = sumLen;
    final LocalSchema schema = db.getSchema().getEmbedded();
    if (persist)
      // An explicit recompute is a schema change: inside a recording session the result is saved and, under HA, shipped to the
      // followers, which adopt it because its epoch is newer than the one they hold
      schema.recordIndexStatisticsChange(() -> {
        ftMetadata.publishScannedCounters(scannedDocs, scannedLen, docsAtStart, lenAtStart, mutationsAtStart);
        ftMetadata.advanceCountersEpoch();
      });
    else {
      // The read/query path never saves the schema, but a repair must not be paid again after a restart: leave it to the next
      // schema save, or to the close
      ftMetadata.publishScannedCounters(scannedDocs, scannedLen, docsAtStart, lenAtStart, mutationsAtStart);
      schema.markDirty();
    }
    // A commit between making its pages visible and applying its delta, at either end of the scan, leaves documents the scan read
    // out of the counters (or about to be counted twice): the result is not exact, and the drift check is armed to find out
    if (commitApplyingAtStart || ftMetadata.isCommitApplying())
      ftMetadata.requireRescan();
    // Report the result so operators can correlate the cold-start latency above with the corpus size that drove it.
    LogManager.instance().log(this, Level.INFO,
        "Recomputed BM25 corpus statistics for type '%s': %d documents, %d total tokens (avgdl=%.2f)", null, typeName, docs,
        sumLen, docs > 0 ? (double) sumLen / docs : 1.0);
  }

  /**
   * Represents a parsed query term with optional field name.
   */
  private static class QueryTerm {
    final String fieldName; // null for unqualified terms
    final String value;

    QueryTerm(final String fieldName, final String value) {
      this.fieldName = fieldName;
      this.value = value;
    }
  }

  /** The terms of a direct-lookup key: a positional {@link PropertyValue} whole, a query text as {@link #parseQueryTerms} parses it. */
  private List<QueryTerm> queryTerms(final Object[] keys, final LookupBudget budget) {
    if (keys.length == 1 && keys[0] instanceof final PropertyValue propertyValue) {
      // Analyzed whole, but its words count as those of any text
      chargeWords(propertyValue.value(), budget);
      return List.of(new QueryTerm(propertyValue.property(), propertyValue.value()));
    }
    return parseQueryTerms(keys.length > 0 && keys[0] != null ? keys[0].toString() : "", budget);
  }

  /** Counts the words of {@code text}, separated as {@link #parseQueryTerms} separates them, without splitting it. */
  private static void chargeWords(final String text, final LookupBudget budget) {
    boolean inWord = false;
    for (int i = 0, length = text.length(); i < length; i++) {
      final char c = text.charAt(i);
      // the characters of the \s of a regular expression
      final boolean space = c == ' ' || c >= '\t' && c <= '\r';
      if (!space && !inWord && --budget.words < 0)
        throw tooLongQueryText();
      inWord = !space;
    }
  }

  /**
   * Analyzes one term of a direct lookup with the query analyzer of its property. The tokens count towards the budget of the
   * lookup as they are produced, so those past it are never collected: a single word can make any number of them.
   */
  private List<String> analyzeQueryTerm(final QueryTerm term, final LookupBudget budget) {
    final List<String> tokens = new ArrayList<>();
    tokenize(queryAnalyzerFor(term.fieldName), term.value, tokens, budget.tokens);
    budget.tokens -= tokens.size();
    return tokens;
  }

  private static FullTextQueryParseException tooLongQueryText() {
    return new FullTextQueryParseException(
        "Invalid search text: more than " + MAX_QUERY_TOKENS + " words or tokens in one full-text lookup");
  }

  /** What is left to one direct lookup of the {@link #MAX_QUERY_TOKENS} words and tokens. Not thread safe: one per lookup. */
  static final class LookupBudget {
    private int words  = MAX_QUERY_TOKENS;
    private int tokens = MAX_QUERY_TOKENS;
  }

  /**
   * Parse query text into terms, identifying field-prefixed terms (field:value).
   * For example, on an index over (title, content), "title:java programming" returns:
   * - QueryTerm(fieldName="title", value="java")
   * - QueryTerm(fieldName=null, value="programming")
   * <p>
   * A colon only introduces a qualifier when the text before it NAMES AN INDEXED PROPERTY. Everything else is
   * literal text handed to the analyzer, which is what the {@code CONTAINSTEXT} operator behind this path documents
   * its argument to be - a value to find, not a query language. Splitting unconditionally turned an ordinary literal
   * carrying a colon (a time, a timestamp, a {@code ns:name}) into a lookup for a qualified key that the corpus
   * never stored, so it matched nothing at all (issue #6382).
   * <p>
   * On a single-property index the qualifier is dropped even when it does name the property: that index stores
   * unprefixed tokens only (see {@link #put}), so {@code label:java} means the same as {@code java} there. That
   * decision is not made here - both query paths ask {@link FullTextQueryExecutor#isUnqualified(List, String)}, so
   * they cannot drift apart again the way they did in issue #6382 (issue #6414, item 4).
   *
   * @param queryText The raw query string.
   * @return A list of parsed QueryTerms.
   *
   * @throws FullTextQueryParseException when the text holds more words than the lookup has left
   */
  private List<QueryTerm> parseQueryTerms(final String queryText, final LookupBudget budget) {
    final List<QueryTerm> terms = new ArrayList<>();
    if (queryText == null || queryText.isEmpty())
      return terms;

    final List<String> propertyNames = getPropertyNames();

    // Split by whitespace to get individual terms. The split stops just past the budget, so the words of a longer text are not
    // materialized: two more than what is left, for the empty part in front of a leading whitespace and for the unsplit rest
    final String[] parts = queryText.split("\\s+", budget.words + 2);
    for (final String part : parts) {
      if (part.isEmpty())
        continue;
      if (--budget.words < 0)
        throw tooLongQueryText();

      // Check for field:value pattern
      final int colonIdx = part.indexOf(':');
      final String storedField = colonIdx > 0 && colonIdx < part.length() - 1 ?
          FullTextQueryExecutor.storedFieldFor(propertyNames, part.substring(0, colonIdx)) :
          null;
      if (storedField != null) {
        // Field-prefixed term: qualified only where qualified keys are stored, i.e. on a multi-property index
        terms.add(new QueryTerm(FullTextQueryExecutor.isUnqualified(propertyNames, part.substring(0, colonIdx)) ?
            null :
            storedField, part.substring(colonIdx + 1)));
      } else {
        // Literal text: the analyzer decides how it tokenizes
        terms.add(new QueryTerm(null, part));
      }
    }
    return terms;
  }

  /**
   * Returns the number of properties in this index.
   * This is derived dynamically from the property names list to ensure
   * correct behavior after database restart (when loaded from disk).
   *
   * @return the number of properties in the index
   */
  private int getPropertyCount() {
    final List<String> props = getPropertyNames();
    return props != null ? props.size() : 1;
  }

  /**
   * Indexes a document.
   * <p>
   * Always treats {@code keys} as the raw property values from {@code DocumentIndexer} and
   * analyzes them into one storage token per non-stop term. The transaction commit replay
   * uses {@link #putReplay}, which forwards already-analyzed tokens to the underlying
   * LSM-Tree unchanged (issue #4073).
   *
   * @param keys The values of the indexed properties for the document.
   * @param rids The RIDs associated with these keys (usually just one).
   */
  @Override
  public void put(final Object[] keys, final RID[] rids) {
    final int docLen = forEachPosting(keys, rids, (token, values) -> underlyingIndex.put(new String[] { token }, values));
    if (underlyingIndex.isStoreTermFrequency())
      countDocuments(rids.length, docLen);
  }

  /**
   * Hands {@code entries} the postings {@link #put} writes into the underlying LSM tree for {@code keys}, the indexed values of the
   * record {@code rid}, instead of writing them: what a rebuild in place sorts into the new content of the index. The tokens are the
   * ones of this index's analyzer, field-prefixed and unprefixed on a multi-property index, and on a BM25 index every posting is a
   * {@link FullTextPostingRID} carrying its term frequency and the document length. The corpus counters are not touched: the record
   * is already counted in them.
   */
  public void forEachBulkEntry(final Object[] keys, final RID rid, final BiConsumer<Object[], RID> entries) {
    forEachPosting(keys, new RID[] { rid }, (token, values) -> entries.accept(new Object[] { token }, values[0]));
  }

  /** Where {@link #forEachPosting} hands each posting: the token and the values stored under it. */
  @FunctionalInterface
  private interface PostingSink {
    void accept(String token, RID[] values);
  }

  /**
   * The postings of a document, the single definition {@link #put} and {@link #forEachBulkEntry} share.
   *
   * @return the length of the document for the BM25 corpus counters, 0 on a CLASSIC index
   */
  private int forEachPosting(final Object[] keys, final RID[] rids, final PostingSink postings) {
    if (underlyingIndex.isStoreTermFrequency())
      return forEachPostingWithStats(keys, rids, postings);

    // CLASSIC similarity: store one posting per token occurrence (RID-only), unchanged behavior.
    if (getPropertyCount() == 1) {
      // Single property - existing behavior
      final List<String> keywords = analyzeText(indexAnalyzer, keys);
      for (final String k : keywords)
        postings.accept(k, rids);
    } else {
      // Multi-property - prefix tokens with field name. The prefixed tokens are analyzed by the property's own analyzer when it has
      // one (issue #12163), the unprefixed ones by the analyzer of the index, the one an unqualified query is analyzed with
      final List<String> propertyNames = getPropertyNames();
      for (int i = 0; i < keys.length && i < propertyNames.size(); i++) {
        if (keys[i] == null)
          continue;
        final String fieldName = propertyNames.get(i);
        final List<String> keywords = analyzeText(indexAnalyzer, new Object[] { keys[i] });
        // Store with field prefix for field-specific queries
        for (final String k : fieldKeywords(i, keys[i], keywords))
          postings.accept(fieldName + ":" + k, rids);
        // Also store without prefix for unqualified queries, escaped when it would read as a field-prefixed key (issue #12162)
        for (final String k : keywords)
          postings.accept(FullTextKeys.unqualifiedKey(propertyNames, k), rids);
      }
    }
    return 0;
  }

  /**
   * BM25 indexing path: aggregates the per-token term frequency and the document length, then hands one posting per distinct
   * token carrying {@link FullTextPostingRID} so scoring can read tf and document length back without re-reading the document. The
   * caller maintains the persisted corpus counters (document count and total length) used to compute the average document length.
   *
   * @return the length of the document
   */
  private int forEachPostingWithStats(final Object[] keys, final RID[] rids, final PostingSink postings) {
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();

    if (getPropertyCount() == 1) {
      final List<String> keywords = analyzeText(indexAnalyzer, keys);
      final Map<String, Integer> tfs = new HashMap<>();
      boolean hasNull = false;
      for (final String k : keywords) {
        // A null token (null indexed value) carries no meaningful tf/docLength: keep it out of the stats so it never becomes a
        // FullTextPostingRID with a bogus tf, but remember it so it can still be put as a plain posting below (letting the
        // configured NULL_STRATEGY decide whether to skip, error, or index it).
        if (k == null) {
          hasNull = true;
          continue;
        }
        tfs.merge(k, 1, Integer::sum);
      }
      final int docLen = documentLength(keywords);
      for (final Map.Entry<String, Integer> e : tfs.entrySet())
        postings.accept(e.getKey(), withStats(db, rids, e.getValue(), docLen));
      if (hasNull)
        // Plain RID (no stats): if NULL_STRATEGY indexes it, the posting carries tf=0/docLength=0 rather than a stale tf.
        postings.accept(null, rids);
      return docLen;
    }

    final List<String> propertyNames = getPropertyNames();

    // PASS 1: analyze every field, accumulate document length and per-field + global term frequencies.
    // Design choice: the unprefixed (field-agnostic) posting carries the GLOBAL tf - the term's total occurrences across all
    // indexed fields of the document - while each field-prefixed posting carries that field's tf. So an unqualified query
    // (`java`) treats a term appearing in both title and body as tf=2, whereas a field-qualified query (`title:java`) sees
    // tf=1. This differs from Lucene's per-field independence and means cross-field repetition boosts unqualified relevance;
    // it is intentional ("how often does the term occur anywhere in the document").
    final Map<String, Integer> globalTf = new HashMap<>();
    final List<String> fieldNames = new ArrayList<>();
    final List<Map<String, Integer>> fieldTfs = new ArrayList<>();
    int docLen = 0;
    for (int i = 0; i < keys.length && i < propertyNames.size(); i++) {
      if (keys[i] == null)
        continue;
      final List<String> keywords = analyzeText(indexAnalyzer, new Object[] { keys[i] });
      docLen += documentLength(keywords);
      for (final String k : keywords)
        globalTf.merge(k, 1, Integer::sum);
      final Map<String, Integer> fieldTf = new HashMap<>();
      for (final String k : fieldKeywords(i, keys[i], keywords))
        fieldTf.merge(k, 1, Integer::sum);
      fieldNames.add(propertyNames.get(i));
      fieldTfs.add(fieldTf);
    }

    // PASS 2: store field-prefixed postings (per-field tf) and unprefixed postings (global tf) now that docLen is known. An unprefixed
    // token that would read as a field-prefixed key is stored escaped (issue #12162).
    for (int f = 0; f < fieldNames.size(); f++) {
      final String fieldName = fieldNames.get(f);
      for (final Map.Entry<String, Integer> e : fieldTfs.get(f).entrySet())
        postings.accept(fieldName + ":" + e.getKey(), withStats(db, rids, e.getValue(), docLen));
    }
    for (final Map.Entry<String, Integer> e : globalTf.entrySet())
      postings.accept(FullTextKeys.unqualifiedKey(propertyNames, e.getKey()), withStats(db, rids, e.getValue(), docLen));
    return docLen;
  }

  /**
   * The length a document counts for in the corpus counters: its analyzed tokens, without the null token {@link #analyzeText}
   * emits for a null value. The ONE definition every writer and the rescan use, so the length a remove subtracts is always the
   * length the put added for the same values (issue #10131). The counters persist what this rule and the analyzer DO over a fixed
   * corpus ({@link FullTextLengthSignature}): change what a token or a null counts for and the counters measured by the old rule are
   * rescanned, with no version to remember to bump (issue #10606).
   */
  static int documentLength(final List<String> tokens) {
    int length = 0;
    for (int i = 0; i < tokens.size(); i++)
      if (tokens.get(i) != null)
        ++length;
    return length;
  }

  /**
   * Wraps the given RIDs into {@link FullTextPostingRID} carrying the term frequency and document length for a posting.
   */
  private static RID[] withStats(final DatabaseInternal db, final RID[] rids, final int tf, final int docLen) {
    final RID[] out = new RID[rids.length];
    for (int i = 0; i < rids.length; i++)
      out[i] = new FullTextPostingRID(db, rids[i].getBucketId(), rids[i].getPosition(), tf, docLen);
    return out;
  }

  /**
   * Counts the documents being indexed in the corpus counters. {@code numDocs} is {@code rids.length}: the standard indexing path
   * passes exactly one RID per document (one document being indexed), so each RID is counted as a distinct document of length
   * {@code docLen}.
   * <p>
   * Inside a transaction the effect is only accumulated, and applied once the transaction commits (see
   * {@link FullTextCorpusDeltas}): a rolled-back insert, or one retried after a {@code ConcurrentModificationException}, never
   * touches the counters. A BM25 query issued later in the SAME open transaction adds the accumulated effect to the committed
   * counters (see {@link #getTypeWideDocumentCount}), so it scores with the statistics its commit will leave, as its document
   * frequencies already count its own postings (issue #14746). Without a transaction the index write is immediate, and so is the
   * count.
   */
  private void countDocuments(final int numDocs, final int docLen) {
    // Counted at once only when the transaction is not in BEGUN, which is exactly when LSMTreeIndex.put() writes the postings at
    // once too (see its status test). A record write is always BEGUN, and the postings a commit applies reach the underlying index
    // through putReplay(), never through here, so a commit that fails while applying them has counted nothing. With no
    // transaction at all the underlying put throws before this is reached. What is left is an index write issued while a commit is
    // in its phases, which is applied immediately like the postings it goes with, and so is its count
    if (ftMetadata == null)
      return;
    final TransactionContext tx = underlyingIndex.getMutableIndex().getDatabase().getTransaction();
    if (tx.getStatus() == TransactionContext.STATUS.BEGUN)
      FullTextCorpusDeltas.record(tx, ftMetadata, logicalIndexName(), numDocs, (long) numDocs * docLen);
    else
      for (int i = 0; i < numDocs; i++)
        ftMetadata.addDocument(docLen);
  }

  /**
   * Takes one document out of the corpus counters, the way {@link #countDocuments} counts one in.
   */
  private void uncountDocument(final int docLen) {
    if (ftMetadata == null)
      return;
    final TransactionContext tx = underlyingIndex.getMutableIndex().getDatabase().getTransaction();
    if (tx.getStatus() == TransactionContext.STATUS.BEGUN)
      FullTextCorpusDeltas.record(tx, ftMetadata, logicalIndexName(), -1, -(long) docLen);
    else
      ftMetadata.removeDocument(docLen);
  }

  /**
   * The name a replica resolves in its own schema to find the counters this index shares with its sibling bucket indexes.
   */
  private String logicalIndexName() {
    return typeIndex != null ? typeIndex.getName() : underlyingIndex.getName();
  }

  /**
   * Removes a document from the index.
   * Tokenizes the input values and removes the corresponding entries from the underlying LSM tree.
   *
   * @param keys The values of the indexed properties to remove.
   */
  @Override
  public void remove(final Object[] keys) {
    if (getPropertyCount() == 1) {
      // Single property - existing behavior
      final List<String> keywords = analyzeText(indexAnalyzer, keys);
      for (final String k : keywords)
        underlyingIndex.remove(new String[] { k });
    } else {
      // Multi-property - remove both prefixed and unprefixed tokens
      final List<String> propertyNames = getPropertyNames();
      for (int i = 0; i < keys.length && i < propertyNames.size(); i++) {
        if (keys[i] == null)
          continue;
        final String fieldName = propertyNames.get(i);
        final List<String> keywords = analyzeText(indexAnalyzer, new Object[] { keys[i] });
        for (final String k : fieldKeywords(i, keys[i], keywords))
          underlyingIndex.remove(new String[] { fieldName + ":" + k });
        // Only the key the unprefixed posting is stored under, unlike remove(keys, rid): this removes a KEY, whatever record holds
        // it. The unescaped key an index written before issue #12162 holds for a token such as "title:java" is the key of the
        // "title" posting of "java" of every record, so removing it here would drop the postings of records this call is not about.
        for (final String k : keywords)
          underlyingIndex.remove(new String[] { FullTextKeys.unqualifiedKey(propertyNames, k) });
      }
    }
  }

  /**
   * The tokens of the field-prefixed postings of the property at {@code index}, whose value is {@code value}: analyzed by the
   * property's own analyzer when it has one (issue #12163), otherwise the {@code keywords} the analyzer of the index gave.
   */
  private List<String> fieldKeywords(final int index, final Object value, final List<String> keywords) {
    final Analyzer propertyAnalyzer = propertyAnalyzers != null ? propertyAnalyzers[index] : null;
    return propertyAnalyzer != null ? analyzeText(propertyAnalyzer, new Object[] { value }) : keywords;
  }

  /**
   * Removes a specific RID associated with the given keys from the index.
   *
   * @param keys The values of the indexed properties.
   * @param rid  The specific RID to remove.
   */
  @Override
  public void remove(final Object[] keys, final Identifiable rid) {
    int docLen = 0;
    if (getPropertyCount() == 1) {
      // Single property - existing behavior
      final List<String> keywords = analyzeText(indexAnalyzer, keys);
      // Not keywords.size(): the null token of a null value is not part of the length the put counted (issue #10131)
      docLen = documentLength(keywords);
      for (final String k : keywords)
        underlyingIndex.remove(new String[] { k }, rid);
    } else {
      // Multi-property - remove both prefixed and unprefixed tokens
      final List<String> propertyNames = getPropertyNames();
      for (int i = 0; i < keys.length && i < propertyNames.size(); i++) {
        if (keys[i] == null)
          continue;
        final String fieldName = propertyNames.get(i);
        final List<String> keywords = analyzeText(indexAnalyzer, new Object[] { keys[i] });
        docLen += documentLength(keywords);
        for (final String k : fieldKeywords(i, keys[i], keywords))
          underlyingIndex.remove(new String[] { fieldName + ":" + k }, rid);
        for (final String k : keywords) {
          final String unqualifiedKey = FullTextKeys.unqualifiedKey(propertyNames, k);
          underlyingIndex.remove(new String[] { unqualifiedKey }, rid);
          if (!unqualifiedKey.equals(k))
            // an index written before issue #12162 stored this token unescaped: its posting goes with the record too
            underlyingIndex.remove(new String[] { k }, rid);
        }
      }
    }

    // Keep the BM25 corpus counters in sync when a document is removed. remove() carries a SINGLE rid (one document), so exactly
    // one removeDocument() call balances the single addDocument() that put() made for that document - the indexing convention is
    // one rid per document. (put() loops addDocument() over its rid array; were remove() ever called with N documents sharing a
    // key it would need the same N decrements, but no caller does that.) docLen is recomputed from the keys supplied at remove
    // time, which are the values the document was indexed with (an update removes the ORIGINAL record's values), and measured by
    // documentLength() exactly as the put measured it. Only a changed analyzer can make the two disagree, and the drift check finds
    // that one: the counters are persisted with the analyzer they were measured with (FullTextIndexMetadata.getLengthSignature()).
    if (underlyingIndex.isStoreTermFrequency())
      uncountDocument(docLen);
  }

  /**
   * Replay entry point invoked by {@code TransactionIndexContext.applyChanges} at commit time
   * (issue #4073). The {@code keys} are already analyzed storage tokens (queued by the
   * underlying LSM-Tree at original-call time), so the wrapper must NOT re-analyze them.
   * Forwards directly to the underlying index, which fixes the latent single-property case
   * where the prior shape-sniff heuristic ({@code keys.length != getPropertyCount()}) would
   * silently re-tokenize already-analyzed tokens (a soundness hazard for non-idempotent
   * analyzers such as stemmers or stop-word filters).
   */
  @Override
  public void putReplay(final Object[] keys, final RID[] rids) {
    underlyingIndex.put(keys, rids);
  }

  @Override
  public void removeReplay(final Object[] keys, final Identifiable rid) {
    underlyingIndex.remove(keys, rid);
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = new JSONObject();
    json.put("type", getType());

    // never getBucketById(): an orphan whose bucket association was lost must still serialize (issue #11569)
    json.put("bucket", IndexInternal.bucketNameForJSON(underlyingIndex.getMutableIndex().getDatabase().getSchema(),
        getAssociatedBucketId(), underlyingIndex.getName()));
    json.put("properties", getPropertyNames());
    json.put("nullStrategy", getNullStrategy());
    json.put("unique", isUnique());
    // Persist analyzer configuration and BM25 settings + corpus counters so they survive a restart (issue #4687). Historically
    // this method dropped the metadata, silently reverting custom analyzers to StandardAnalyzer on reload.
    if (ftMetadata != null)
      ftMetadata.writeToJSON(json);
    return json;
  }

  @Override
  public IndexInternal getAssociatedIndex() {
    return null;
  }

  @Override
  public long countEntries() {
    return underlyingIndex.countEntries();
  }

  @Override
  public boolean compact() throws IOException, InterruptedException {
    return underlyingIndex.compact();
  }

  @Override
  public IndexMetadata getMetadata() {
    return underlyingIndex.getMetadata();
  }

  /**
   * The analyzers, query-parser options and BM25 configuration live here, not on the underlying LSM-Tree, so a site
   * carrying this definition into a new index file has to read them from this instance (issue #5723).
   */
  @Override
  public IndexMetadata getMetadataForNewFile() {
    return ftMetadata != null ? ftMetadata : underlyingIndex.getMetadata();
  }

  @Override
  public boolean isCompacting() {
    return underlyingIndex.isCompacting();
  }

  @Override
  public boolean isAwaitingFill() {
    return underlyingIndex.isAwaitingFill();
  }

  @Override
  public void setAwaitingFill(final boolean awaitingFill) {
    underlyingIndex.setAwaitingFill(awaitingFill);
  }

  /**
   * A full-text index stores its terms in an ordinary LSM string index, so it is exposed to the same physical
   * key-order mismatch after an upgrade (#5802) - and its terms are user text, which is where non-ASCII characters
   * actually live.
   */
  @Override
  public String getUpgradeWarning() {
    final String underlyingWarning = underlyingIndex.getUpgradeWarning();
    if (underlyingWarning != null)
      return underlyingWarning;
    // The definition names per-field analyzers its postings were not written with (issue #12163)
    if (ftMetadata == null || ftMetadata.getFieldAnalyzers().isEmpty() || ftMetadata.isFieldAnalyzersApplied())
      return null;
    return "The per-field analyzers " + ftMetadata.getFieldAnalyzers() + " of this full-text index are not applied: its postings "
        + "were written by a version that ignored them, so every property is still analyzed with the analyzer of the index, at "
        + "write and at query time, until the index is rebuilt";
  }

  @Override
  public boolean scheduleCompaction() {
    return underlyingIndex.scheduleCompaction();
  }

  @Override
  public String getMostRecentFileName() {
    return underlyingIndex.getMostRecentFileName();
  }

  @Override
  public void setMetadata(final IndexMetadata metadata) {
    underlyingIndex.setMetadata(metadata);
  }

  @Override
  public boolean setStatus(final INDEX_STATUS[] expectedStatuses, final INDEX_STATUS newStatus) {
    return underlyingIndex.setStatus(expectedStatuses, newStatus);
  }

  @Override
  public void setMetadata(final JSONObject indexJSON) {
    underlyingIndex.setMetadata(indexJSON);
    // A schema reload on a node that already holds this index (an HA follower applying the schema its leader shipped) keeps the
    // live counters, which the replicated transactions maintain; only counters recomputed since, on the leader, replace them
    if (ftMetadata != null)
      ftMetadata.adoptPersistedCounters(indexJSON);
  }

  @Override
  public String getTypeName() {
    return underlyingIndex.getTypeName();
  }

  @Override
  public List<String> getPropertyNames() {
    return underlyingIndex.getPropertyNames();
  }

  @Override
  public void close() {
    underlyingIndex.close();
  }

  @Override
  public void drop() {
    underlyingIndex.drop();
  }

  @Override
  public String getName() {
    return underlyingIndex.getName();
  }

  @Override
  public Map<String, Long> getStats() {
    return underlyingIndex.getStats();
  }

  @Override
  public LSMTreeIndexAbstract.NULL_STRATEGY getNullStrategy() {
    return underlyingIndex.getNullStrategy();
  }

  @Override
  public void setNullStrategy(final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    underlyingIndex.setNullStrategy(nullStrategy);
  }

  @Override
  public int getFileId() {
    return underlyingIndex.getFileId();
  }

  @Override
  public boolean isUnique() {
    return false;
  }

  @Override
  public PaginatedComponent getComponent() {
    return underlyingIndex.getComponent();
  }

  @Override
  public Type[] getKeyTypes() {
    return underlyingIndex.getKeyTypes();
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    return underlyingIndex.getBinaryKeyTypes();
  }

  @Override
  public int getAssociatedBucketId() {
    return underlyingIndex.getAssociatedBucketId();
  }

  @Override
  public boolean supportsOrderedIterations() {
    return false;
  }

  @Override
  public boolean isAutomatic() {
    // Delegated rather than re-derived from getPropertyNames(): the list is never null (IndexMetadata coerces a
    // missing one to empty), so the local test was the same always-true answer issue #5780 removed.
    return underlyingIndex.isAutomatic();
  }

  @Override
  public int getPageSize() {
    return underlyingIndex.getPageSize();
  }

  @Override
  public List<Integer> getFileIds() {
    return underlyingIndex.getFileIds();
  }

  @Override
  public void setTypeIndex(final TypeIndex typeIndex) {
    this.typeIndex = typeIndex;
  }

  @Override
  public TypeIndex getTypeIndex() {
    return typeIndex;
  }

  /**
   * Builds the full-text index over the records already present in the type (issue #4733). Unlike a plain LSM-Tree index, the
   * full-text index must route every record through THIS wrapper's {@link #put} so the property values are analyzed/tokenized
   * (and, for BM25, carry tf/docLength). Delegating to {@code underlyingIndex.build()} would instead feed the raw, per-property
   * value array straight to the single-key underlying LSM-Tree: a multi-property index then crashes with
   * "Index N out of bounds for length 1" (the underlying index has one key type but receives N property values), and a
   * single-property index would store untokenized raw values. So the scan is performed here, indexing through {@code this}.
   */
  @Override
  public long build(final int buildIndexBatchSize, final boolean sharesCallerTransaction,
      final BuildIndexCallback callback) {
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    final String typeName = getTypeName();
    if (typeName == null)
      throw new IndexException("Cannot build index '" + getName() + "' because metadata information are missing");

    if (!setStatus(new INDEX_STATUS[] { INDEX_STATUS.AVAILABLE }, INDEX_STATUS.UNAVAILABLE))
      throw new NeedRetryException("Error on building index '" + getName() + "' because not available");

    final AtomicLong total = new AtomicLong();
    try {
      final String bucketName = db.getSchema().getBucketById(getAssociatedBucketId()).getName();
      LogManager.instance().log(this, Level.INFO, "Building full-text index '%s' on %s...", getName(),
          typeName + getPropertyNames());

      db.scanBucket(bucketName, record -> {
        final Document source = IndexInternal.buildSourceRecord(db, record, sharesCallerTransaction);
        db.getIndexer().addToIndex(LSMTreeFullTextIndex.this, record.getIdentity(), source);
        total.incrementAndGet();
        IndexBuildTestHooks.recordIndexed(LSMTreeFullTextIndex.this, record.getIdentity());

        IndexInternal.commitBuildBatch(db, total.get(), buildIndexBatchSize, sharesCallerTransaction);

        if (callback != null)
          callback.onDocumentIndexed(source, total.get());

        return true;
      }, (rid, exception) -> {
        if (exception instanceof RuntimeException re)
          throw re;
        throw new IndexException("Error on building index '" + getName() + "' at record " + rid, exception);
      });
    } finally {
      setStatus(new INDEX_STATUS[] { INDEX_STATUS.UNAVAILABLE }, INDEX_STATUS.AVAILABLE);
    }

    return total.get();
  }

  @Override
  public Schema.INDEX_TYPE getType() {
    return Schema.INDEX_TYPE.FULL_TEXT;
  }

  /**
   * Returns the query analyzer.
   *
   * @return the query analyzer
   */
  public Analyzer getAnalyzer() {
    return queryAnalyzer;
  }

  /**
   * The analyzer a Lucene query on this index is parsed with: for a clause qualified to a property that has an analyzer of its own,
   * that analyzer, otherwise the query analyzer (issue #12163). The field names the parser hands it are the qualifiers, the stored
   * property name or its base name.
   */
  Analyzer getParserAnalyzer() {
    return parserAnalyzer;
  }

  /** The analyzer of {@code storedProperty} when it has one of its own (issue #12163), or null. */
  Analyzer getPropertyAnalyzer(final String storedProperty) {
    if (propertyAnalyzers == null || storedProperty == null)
      return null;
    final int index = getPropertyNames().indexOf(storedProperty);
    return index >= 0 && index < propertyAnalyzers.length ? propertyAnalyzers[index] : null;
  }

  /** The analyzer a direct-lookup term qualified to {@code storedProperty} is analyzed with (null: unqualified). */
  private Analyzer queryAnalyzerFor(final String storedProperty) {
    final Analyzer propertyAnalyzer = getPropertyAnalyzer(storedProperty);
    return propertyAnalyzer != null ? propertyAnalyzer : queryAnalyzer;
  }

  /**
   * Returns the index analyzer.
   *
   * @return the index analyzer
   */
  public Analyzer getIndexAnalyzer() {
    return indexAnalyzer;
  }

  /**
   * The postings of one token, read as it is stored: no analyzer, no query parser, no score. A token of a single-property index
   * is stored under its own text (issue #12162), so this answers the records whose value the index analyzer turned into
   * {@code token}. The cursor sees the writes of the running transaction, as every lookup of the index does. Used by the Cypher
   * TEXT index search (issue #13472), which builds the tokens with the analyzer of the index itself.
   */
  public IndexCursor getToken(final String token) {
    return underlyingIndex.get(new String[] { FullTextKeys.unqualifiedKey(getPropertyNames(), token) });
  }

  /**
   * Returns the full-text index metadata.
   *
   * @return the metadata, or null if using defaults
   */
  public FullTextIndexMetadata getFullTextMetadata() {
    return ftMetadata;
  }

  /**
   * Iterates the underlying LSM-Tree starting at the given key.
   * Used by full-text query executors to support prefix and wildcard scans.
   *
   * @param ascendingOrder true for ascending iteration, false for descending
   * @param fromKeys       the starting key (single-element String array). May be null for full scan.
   * @param inclusive      whether the start key is inclusive
   *
   * @return cursor over the underlying index entries
   */
  public IndexCursor iterateUnderlying(final boolean ascendingOrder, final Object[] fromKeys, final boolean inclusive) {
    if (fromKeys == null)
      return underlyingIndex.iterator(ascendingOrder);
    return underlyingIndex.iterator(ascendingOrder, fromKeys, inclusive);
  }

  @Override
  public boolean isValid() {
    return underlyingIndex.isValid();
  }

  /**
   * Creates an analyzer from the metadata configuration.
   *
   * @param metadata    the full-text index metadata (may be null)
   * @param forIndexing true for indexing analyzer, false for query analyzer
   *
   * @return the configured analyzer, or StandardAnalyzer if metadata is null
   */
  private static Analyzer createAnalyzer(final FullTextIndexMetadata metadata, final boolean forIndexing) {
    if (metadata == null)
      return new StandardAnalyzer();

    // The analyzer of the only property of a one-property index is the analyzer of the index (issue #12163)
    final String onlyPropertyAnalyzer = metadata.propertyNames != null && metadata.propertyNames.size() == 1 ?
        appliedFieldAnalyzerClass(metadata, metadata.propertyNames.getFirst()) :
        null;
    final String analyzerClass = onlyPropertyAnalyzer != null ? onlyPropertyAnalyzer :
        forIndexing ? metadata.getIndexAnalyzerClass() : metadata.getQueryAnalyzerClass();
    return instantiateAnalyzer(analyzerClass);
  }

  /**
   * Instantiates the analyzer a METADATA key of the definition names (the analyzer of the index, its index and query analyzers, and
   * the {@code <field>_analyzer} of each property). The class is not initialized until it is known to be a Lucene {@link Analyzer}:
   * a class that is none must not run its static initializer, let alone its constructor, because a definition named it.
   */
  private static Analyzer instantiateAnalyzer(final String analyzerClass) {
    try {
      final Class<?> clazz = Class.forName(analyzerClass, false, LSMTreeFullTextIndex.class.getClassLoader());
      if (!Analyzer.class.isAssignableFrom(clazz))
        throw new ClassCastException("The class is not a Lucene Analyzer");
      return (Analyzer) clazz.getDeclaredConstructor().newInstance();
    } catch (final Exception e) {
      throw new AnalyzerNotInstantiableException("Cannot instantiate analyzer: " + analyzerClass, e);
    }
  }

  /**
   * The class of the analyzer {@code property} has of its own, or null: the one the definition names for it, unless the postings
   * were written without it by a version that ignored per-field analyzers (issue #12163), whose index goes on analyzing every
   * property with the analyzer of the index until it is rebuilt.
   */
  private static String appliedFieldAnalyzerClass(final FullTextIndexMetadata metadata, final String property) {
    if (!metadata.isFieldAnalyzersApplied())
      return null;
    return metadata.getFieldAnalyzers().get(property);
  }

  /** One analyzer per property of a multi-property index, null where the property has none of its own; null when none has one. */
  private static Analyzer[] createPropertyAnalyzers(final FullTextIndexMetadata metadata) {
    if (metadata == null || metadata.propertyNames == null || metadata.propertyNames.size() < 2 || metadata.getFieldAnalyzers()
        .isEmpty())
      return null;
    final Analyzer[] analyzers = new Analyzer[metadata.propertyNames.size()];
    boolean any = false;
    for (int i = 0; i < analyzers.length; i++) {
      final String analyzerClass = appliedFieldAnalyzerClass(metadata, metadata.propertyNames.get(i));
      if (analyzerClass != null) {
        analyzers[i] = instantiateAnalyzer(analyzerClass);
        any = true;
      }
    }
    return any ? analyzers : null;
  }

  /** The analyzer of the query parser: each qualifier of a property with an analyzer of its own picks it, by stored or base name. */
  private static Analyzer createParserAnalyzer(final FullTextIndexMetadata metadata, final Analyzer[] propertyAnalyzers,
      final Analyzer queryAnalyzer) {
    if (propertyAnalyzers == null)
      return queryAnalyzer;
    final Map<String, Analyzer> byField = new HashMap<>();
    for (int i = 0; i < propertyAnalyzers.length; i++)
      if (propertyAnalyzers[i] != null) {
        final String property = metadata.propertyNames.get(i);
        byField.put(property, propertyAnalyzers[i]);
        byField.put(Index.basePropertyName(property), propertyAnalyzers[i]);
      }
    return new DelegatingAnalyzerWrapper(Analyzer.PER_FIELD_REUSE_STRATEGY) {
      @Override
      protected Analyzer getWrappedAnalyzer(final String fieldName) {
        final Analyzer propertyAnalyzer = byField.get(fieldName);
        return propertyAnalyzer != null ? propertyAnalyzer : queryAnalyzer;
      }
    };
  }

  /**
   * Analyzes the input text using the provided Lucene Analyzer.
   * Tokenizes the text and returns a list of tokens (strings).
   *
   * @param analyzer The Lucene Analyzer to use.
   * @param text     The input text objects to analyze.
   * @return A list of tokens extracted from the text.
   */
  public List<String> analyzeText(final Analyzer analyzer, final Object[] text) {
    return analyze(analyzer, text);
  }

  /**
   * {@link #analyzeText} without an index: the analysis keeps no state of it, and the signature of the length a document counts for
   * (see {@link FullTextLengthSignature}) must run the very same code the writers run.
   */
  static List<String> analyze(final Analyzer analyzer, final Object[] text) {
    final List<String> tokens = new ArrayList<>();

    for (final Object t : text) {
      if (t == null)
        // Emit a null token so a null value still reaches the underlying index and its configured NULL_STRATEGY (SKIP/ERROR) is
        // enforced. Callers that compute document length exclude these null tokens (see putWithStats).
        tokens.add(null);
      else if (t instanceof Collection<?> collection) {
        // A LIST BY ITEM property value: tokenize each element under the same field (union of the list's terms), issue #5181.
        // Null elements are skipped (an absent list item is not a null field, so it must not trigger NULL_STRATEGY here).
        for (final Object element : collection)
          if (element != null)
            tokenize(analyzer, element, tokens);
      } else if (t instanceof Object[] array) {
        for (final Object element : array)
          if (element != null)
            tokenize(analyzer, element, tokens);
      } else
        tokenize(analyzer, t, tokens);
    }
    return tokens;
  }

  /**
   * Tokenizes a single non-null value with the analyzer and appends the resulting tokens to {@code tokens}.
   */
  private static void tokenize(final Analyzer analyzer, final Object value, final List<String> tokens) {
    tokenize(analyzer, value, tokens, Integer.MAX_VALUE);
  }

  /**
   * {@link #tokenize(Analyzer, Object, List)} for the text of a direct lookup, refused when the analyzer makes more than
   * {@code maxTokens} tokens of it. Indexed values have no such bound.
   */
  private static void tokenize(final Analyzer analyzer, final Object value, final List<String> tokens, final int maxTokens) {
    final TokenStream tokenizer = analyzer.tokenStream(ANALYZED_FIELD, value.toString());
    try {
      tokenizer.reset();
      final CharTermAttribute termAttribute = tokenizer.getAttribute(CharTermAttribute.class);

      try {
        int left = maxTokens;
        while (tokenizer.incrementToken()) {
          if (--left < 0)
            throw tooLongQueryText();
          tokens.add(termAttribute.toString());
        }

      } catch (final IOException e) {
        throw new IndexException("Error on analyzing text", e);
      }
    } catch (final IOException e) {
      throw new IndexException("Error on tokenizer", e);
    } finally {
      try {
        tokenizer.close();
      } catch (final IOException e) {
        // IGNORE IT
      }
    }
  }

  /**
   * The positions the analyzer gives the {@code wanted} tokens in one indexed value, as Lucene would index it (issue #12165): each
   * token one position increment after the previous one, so a removed stop word leaves its hole, and the elements of a list one
   * sequence, the analyzer's position increment gap apart. Per token, its count is in the first cell and its positions follow in
   * ascending order.
   */
  static Map<String, int[]> tokenPositions(final Analyzer analyzer, final Object value, final Set<String> wanted) {
    final Map<String, int[]> positions = new HashMap<>();
    final int[] position = { -1 };
    if (value instanceof final Collection<?> collection) {
      boolean first = true;
      for (final Object element : collection)
        if (element != null) {
          if (!first)
            position[0] += analyzer.getPositionIncrementGap(ANALYZED_FIELD);
          first = false;
          addPositions(analyzer, element, wanted, positions, position);
        }
    } else if (value instanceof final Object[] array) {
      boolean first = true;
      for (final Object element : array)
        if (element != null) {
          if (!first)
            position[0] += analyzer.getPositionIncrementGap(ANALYZED_FIELD);
          first = false;
          addPositions(analyzer, element, wanted, positions, position);
        }
    } else
      addPositions(analyzer, value, wanted, positions, position);
    return positions;
  }

  private static void addPositions(final Analyzer analyzer, final Object value, final Set<String> wanted,
      final Map<String, int[]> positions, final int[] position) {
    try (final TokenStream stream = analyzer.tokenStream(ANALYZED_FIELD, value.toString())) {
      final CharTermAttribute term = stream.addAttribute(CharTermAttribute.class);
      final PositionIncrementAttribute increment = stream.addAttribute(PositionIncrementAttribute.class);
      stream.reset();
      while (stream.incrementToken()) {
        position[0] += increment.getPositionIncrement();
        final String token = term.toString();
        if (!wanted.contains(token))
          continue;
        int[] list = positions.get(token);
        if (list == null) {
          list = new int[4];
          positions.put(token, list);
        } else if (list[0] + 1 == list.length) {
          list = Arrays.copyOf(list, list.length * 2);
          positions.put(token, list);
        }
        list[++list[0]] = position[0];
      }
      stream.end();
      // the hole a trailing stop word leaves, as Lucene keeps it before the next value
      position[0] += increment.getPositionIncrement();
    } catch (final IOException e) {
      throw new IndexException("Error on analyzing text", e);
    }
  }

  /**
   * Search for documents similar to the source document(s) using More Like This algorithm.
   * <p>
   * The algorithm works as follows:
   * 1. Extract terms from source documents using the configured analyzer
   * 2. Calculate document frequencies for each term
   * 3. Select top terms using TF-IDF scoring and configured filters
   * 4. Execute an OR query across selected terms, accumulating scores
   * 5. Optionally exclude source documents from results
   * 6. Return results sorted by score in descending order
   *
   * @param sourceRids the RIDs of source documents to find similar documents for
   * @param config     the More Like This configuration parameters
   *
   * @return cursor over matching documents, sorted by similarity score descending
   *
   * @throws IllegalArgumentException if sourceRids is null, empty, or exceeds maxSourceDocs
   */
  public IndexCursor searchMoreLikeThis(final Set<RID> sourceRids, final MoreLikeThisConfig config) {
    return searchMoreLikeThis(sourceRids, config, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #searchMoreLikeThis(Set, MoreLikeThisConfig)} stopping through {@code guard} while it walks the postings of the
   * selected terms, when the statement it runs for is terminated or past its deadline (issue #9894). This answers for this bucket
   * alone, its terms selected from this bucket's document frequencies and document count, as {@link #resolveTotalDocs()} does for
   * a bucket-level lookup: the logical index is searched through {@link FullTextSearch#searchMoreLikeThis}.
   */
  public IndexCursor searchMoreLikeThis(final Set<RID> sourceRids, final MoreLikeThisConfig config, final WorkGuard guard) {
    // A bucket the caller may not read answers nothing: its matches are not the caller's, and its size is not either
    return searchMoreLikeThis(isBucketReadable() ? List.of(this) : List.of(), sourceRids, config, guard, null);
  }

  /**
   * More Like This over the bucket indexes of one logical index. The terms are selected once, from each term's document frequency
   * summed over every bucket and from the documents of every bucket, and then matched in each bucket (issue #14748): selecting them
   * per bucket made minDocFreq, maxDocFreqPercent, the TF-IDF ranking and maxQueryTerms depend on how the records are spread over
   * the buckets, as the BM25 statistics did before #5267 and the fuzzy expansions before #12478. The caller hands only the buckets
   * the user may read, so both counts are those of the documents the user may read.
   *
   * @param check told the terms selected, to hold a record read after the search to them (issue #16121), or null
   */
  static IndexCursor searchMoreLikeThis(final List<LSMTreeFullTextIndex> bucketIndexes, final Set<RID> sourceRids,
      final MoreLikeThisConfig config, final WorkGuard guard, final MoreLikeThisRecordCheck check) {
    // Once on entry and once per term and bucket looked up, then every 1024 postings: a walk can be shorter than the interval
    guard.check();
    if (sourceRids == null)
      throw new IllegalArgumentException("sourceRids cannot be null");
    if (sourceRids.isEmpty())
      throw new IllegalArgumentException("sourceRids cannot be empty");
    if (sourceRids.size() > config.getMaxSourceDocs())
      throw new IllegalArgumentException(
          "Number of source documents (" + sourceRids.size() + ") exceeds maxSourceDocs (" + config.getMaxSourceDocs() + ")");

    if (bucketIndexes.isEmpty())
      return new TempIndexCursor(Collections.emptyList());

    // Step 1 & 2: Extract terms from source documents and count term frequencies. Every bucket index of a logical index shares its
    // properties and analyzers, so any of them reads the terms of a source the same way
    final LSMTreeFullTextIndex first = bucketIndexes.getFirst();
    final Map<String, Integer> termFreqs = first.sourceTermFrequencies(sourceRids);
    if (termFreqs.isEmpty())
      return new TempIndexCursor(Collections.emptyList());

    final List<String> propertyNames = first.getPropertyNames();

    // Step 3: Get the document frequency of each term over every bucket
    final Map<String, Integer> docFreqs = new HashMap<>();
    int ticks = 0;
    for (final String term : termFreqs.keySet()) {
      final String key = FullTextKeys.unqualifiedKey(propertyNames, term);
      int docCount = 0;
      for (final LSMTreeFullTextIndex ftIndex : bucketIndexes) {
        // Once per lookup: a term no bucket holds has no posting to tick on, and the sources can hold many of them
        guard.check();
        try (final IndexCursor termCursor = ftIndex.getPostings(key)) {
          while (termCursor.hasNext()) {
            guard.checkPeriodically(++ticks);
            // a deletion marker carries a negative bucket id: it is not a live document
            if (termCursor.next().getIdentity().getBucketId() >= 0)
              docCount++;
          }
        }
      }
      docFreqs.put(term, docCount);
    }

    // The documents of the same buckets the frequencies above count, so every df is at most N. The live record count is exact,
    // unlike the max-df proxy used once, which understated the IDF of a term shared by many documents
    final int totalDocs = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, FullTextSearch.documentsOf(bucketIndexes)));

    // Step 4: Select top terms using MoreLikeThisQueryBuilder
    final List<String> topTerms = new MoreLikeThisQueryBuilder(config).selectTopTerms(termFreqs, docFreqs, totalDocs);
    if (topTerms.isEmpty())
      return new TempIndexCursor(Collections.emptyList());
    if (check != null)
      check.add(bucketIndexes, topTerms);

    // Step 5: Execute OR query in every bucket and accumulate scores
    final Map<RID, Integer> scoreMap = new HashMap<>();
    for (final String term : topTerms) {
      final String key = FullTextKeys.unqualifiedKey(propertyNames, term);
      for (final LSMTreeFullTextIndex ftIndex : bucketIndexes) {
        guard.check();
        try (final IndexCursor termCursor = ftIndex.getPostings(key)) {
          while (termCursor.hasNext()) {
            guard.checkPeriodically(++ticks);
            final RID rid = termCursor.next().getIdentity();
            if (rid.getBucketId() >= 0)
              scoreMap.merge(rid, 1, Integer::sum);
          }
        }
      }
    }

    // Step 6: Exclude source documents if configured
    if (config.isExcludeSource()) {
      for (final RID sourceRid : sourceRids)
        scoreMap.remove(sourceRid);
    }

    // Step 7: Build result list sorted by score descending
    final List<IndexCursorEntry> results = new ArrayList<>(scoreMap.size());
    for (final Map.Entry<RID, Integer> entry : scoreMap.entrySet())
      results.add(new IndexCursorEntry(null, canonicalRID(entry.getKey()), entry.getValue()));

    if (results.size() > 1) {
      guard.check();
      // Best score first, equal scores by RID, as every other ranked result of this index: not the iteration order of `scoreMap`,
      // which is whatever RID.hashCode() makes it
      results.sort((a, b) -> {
        final int byScore = Integer.compare(b.score, a.score);
        return byScore != 0 ? byScore : a.record.getIdentity().compareTo(b.record.getIdentity());
      });
    }

    return new TempIndexCursor(results);
  }

  /**
   * The terms the index holds for the source documents, each with the number of times the sources hold it, from the keys the
   * writers put: a BY ITEM property is read from its list, not as a property called "tags by item" that no document has (issue
   * #10209).
   */
  private Map<String, Integer> sourceTermFrequencies(final Set<RID> sourceRids) {
    final Map<String, Integer> termFreqs = new HashMap<>();
    final List<String> propertyNames = getPropertyNames();
    if (propertyNames == null || propertyNames.isEmpty())
      return termFreqs;

    final DatabaseInternal db = underlyingIndex.getComponent().getDatabase();
    for (final RID sourceRid : sourceRids) {
      final Identifiable identifiable = db.lookupByRID(sourceRid, true);
      if (identifiable == null)
        continue;

      db.getIndexer().forEachIndexKey(this, (Document) identifiable, keys -> {
        for (final String token : analyzeText(indexAnalyzer, keys))
          if (token != null)
            termFreqs.merge(token, 1, Integer::sum);
      });
    }
    return termFreqs;
  }
}
