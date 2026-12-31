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
package com.arcadedb.query.opencypher.optimizer.statistics;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.SchemaIndexes;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;
import com.arcadedb.query.sql.executor.SelectExecutionPlanner;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeHierarchy;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiPredicate;

/**
 * Collects and provides runtime statistics for query optimization.
 * Statistics are collected on-demand and stored in-memory for the current query.
 *
 * Most estimators use ArcadeDB's cached Bucket.count() (O(1)); {@link #getMeanEdgesPerConnectedPair}
 * is the exception - it samples up to {@value #MULTIPLICITY_SAMPLE_LIMIT} edge records per call.
 */
public class StatisticsProvider {
  // Bounded sample size for multiplicity estimation, so a busy edge type is never fully scanned during planning.
  private static final int    MULTIPLICITY_SAMPLE_LIMIT             = 2000;
  private static final double DEFAULT_MEAN_EDGES_PER_CONNECTED_PAIR = 1.0;
  // Prefix sampling can overestimate badly if the sampled prefix happens to land entirely inside one
  // heavily-parallel pair's edges; cap the blast radius the same way calculateAverageDegree does.
  private static final double MAX_MEAN_EDGES_PER_CONNECTED_PAIR     = 1000.0;
  // Entries read at each end of an index to learn how many rows a key holds
  private static final int    KEY_SAMPLE_LIMIT                      = 256;

  private final DatabaseInternal database;
  private final Map<String, TypeStatistics> typeStatsCache;
  private final Map<String, List<IndexStatistics>> indexStatsCache;
  // The Cypher TEXT indexes of each type, apart from the key indexes above: they answer a trigram search, never a seek or a range
  private final Map<String, List<IndexStatistics>> textIndexStatsCache;
  private final Map<String, Double> averageDegreeCache;
  private final Map<String, Double> meanEdgesPerConnectedPairCache;
  // Database-scoped, shared across every StatisticsProvider (i.e. every CypherOptimizer/query) on this
  // database, so a hot edge type is not resampled on every plan (#5834).
  private final GraphStatisticsCache graphStatisticsCache;
  // An estimate was made over the vertex types the current user may read, see isEstimatedForItsUser()
  private       boolean              estimatedForItsUser;

  public StatisticsProvider(final DatabaseInternal database) {
    this.database = database;
    this.typeStatsCache = new HashMap<>();
    this.indexStatsCache = new HashMap<>();
    this.textIndexStatsCache = new HashMap<>();
    this.averageDegreeCache = new HashMap<>();
    this.meanEdgesPerConnectedPairCache = new HashMap<>();
    // Some tests subclass StatisticsProvider with a null database, overriding every method that would
    // touch it - preserve that contract by not dereferencing database here.
    this.graphStatisticsCache = database != null ? database.getGraphStatisticsCache() : null;
  }

  /**
   * Collects statistics for all types referenced in the query.
   * This is called once per query to populate the cache.
   *
   * @param typeNames list of type names referenced in the query
   */
  public void collectStatistics(final Collection<String> typeNames) {
    final Schema schema = database.getSchema();

    for (final String typeName : typeNames) {
      if (typeStatsCache.containsKey(typeName)) {
        continue; // Already collected
      }

      // Skip types that do not exist in the schema (issue #4090).
      final DocumentType type = schema.getTypeOrNull(typeName);
      if (type == null)
        continue;

      // Polymorphic, as MATCH (n:Label) is: a supertype whose records all live in its subtypes is not an empty label, and a free
      // scan of it used to be chosen as the outer side of a join (issue #12280)
      final long recordCount = database.countType(typeName, true);
      final boolean isVertexType = type instanceof VertexType;

      final TypeStatistics typeStats = new TypeStatistics(typeName, recordCount, isVertexType);
      typeStatsCache.put(typeName, typeStats);

      // Collect index statistics for this type
      collectIndexStatistics(type);
    }
  }

  /**
   * Collects index metadata for a given type.
   */
  private void collectIndexStatistics(final DocumentType type) {
    final String typeName = type.getName();
    final List<IndexStatistics> indexStatsList = new ArrayList<>();
    List<IndexStatistics> textIndexStatsList = null;

    // Polymorphic: an index declared on a supertype is inherited by this type and is just as seekable from
    // it, so leaving it out of the statistics is what made the planner fall back to a full label scan for a
    // child type whose only index lives on its parent (issue #7021). NodeIndexSeek resolves the index it is
    // handed polymorphically and filters the cursor by the queried label, exactly as SQL's
    // FETCH FROM INDEX / FILTER ITEMS BY TYPE plan does.
    // The last attempt of a statement whose index kept going away is planned without the key indexes (issue #15397): a TEXT index
    // stays, there is no scan to answer by its trigrams
    for (final TypeIndex index : WithoutKeyIndexes.filterReadyForQueries(type.getAllIndexes(true))) {
      // Only a key index can anchor a seek or a range scan: a FULL_TEXT, vector or geospatial index handed an
      // equality answers by token or similarity, and misses what it cannot tokenize (issue #8439)
      final List<String> propertyNames = index.getPropertyNamesIfExactKeyLookup();
      if (propertyNames == null) {
        // A TEXT index answers CONTAINS, STARTS WITH and ENDS WITH by its trigrams (issue #13472), in a list of its own
        try {
          if (TextTrigramAnalyzer.isTextIndex(index)) {
            if (textIndexStatsList == null)
              textIndexStatsList = new ArrayList<>(1);
            textIndexStatsList.add(new IndexStatistics(typeName, index.getPropertyNames(), false, index.getName(), false, false));
          }
        } catch (final IndexException e) {
          // dropped or rebuilt by a concurrent DDL while being read: not a candidate (issue #8918)
        }
        continue;
      }
      try {
        indexStatsList.add(new IndexStatistics(
            typeName,
            propertyNames,
            index.isUnique(),
            index.getName(),
            SelectExecutionPlanner.holdsFoldedKeys(index),
            // a range over the leading column of a composite index whose other columns can leave a record without an entry
            // (one indexed BY ITEM, or null in an index that skips nulls) misses it: such an index answers its whole key only,
            // as a hash index does (issue #11576)
            index.supportsOrderedIterations() && index.prefixReachesEveryRecord(1),
            // its whole iteration is n.p IS NOT NULL (issue #12285)
            SelectExecutionPlanner.isNotNullIndexProperty(index, type) != null
        ));
      } catch (final IndexException e) {
        // dropped or rebuilt by a concurrent DDL while being read: not a candidate (issue #8918)
      }
    }

    indexStatsCache.put(typeName, indexStatsList);
    if (textIndexStatsList != null)
      textIndexStatsCache.put(typeName, textIndexStatsList);
    else
      textIndexStatsCache.remove(typeName);
  }

  /**
   * Whether a {@code BY ITEM} index over a LIST property of the type holds its items under a key that finds every record Cypher
   * equality finds: the list is declared of STRING or of a whole-number type, whose key is the value itself. A seek of an item
   * may find more records than the predicate keeps (the WHERE still runs on each), never fewer. Any other list is left to the scan:
   * <ul>
   *   <li>an untyped list, or one of LIST, MAP or EMBEDDED, can hold a nested list or map, which is keyed by its text, and Cypher
   *   equality does not follow it ({@code {k: 1.0}} equals {@code {k: 1}}, the keys {@code {k=1.0}} and {@code {k=1}} differ);</li>
   *   <li>BOOLEAN, LINK, BINARY and the arrays are keyed by their text;</li>
   *   <li>FLOAT, DOUBLE and DECIMAL are keyed by their encoding, where Cypher equality compares values ({@code 0.0 = -0.0}, and
   *   {@code 1.0} equals {@code 1.00});</li>
   *   <li>a temporal item is keyed at the precision of its type, which a value of another precision has to be narrowed to.</li>
   * </ul>
   *
   * @param typeName     the label the index is read through
   * @param propertyName the LIST property
   */
  public boolean isByItemKeyExact(final String typeName, final String propertyName) {
    final DocumentType type = database != null ? database.getSchema().getTypeOrNull(typeName) : null;
    final Property property = type != null ? type.getPolymorphicPropertyIfExists(propertyName) : null;
    if (property == null || property.getType() != Type.LIST || property.getOfType() == null)
      return false;
    final Type itemType = Type.getTypeByName(property.getOfType());
    return itemType == Type.STRING || itemType == Type.BYTE || itemType == Type.SHORT || itemType == Type.INTEGER
        || itemType == Type.LONG;
  }

  /**
   * Returns statistics for a specific type.
   *
   * @param typeName the type name
   * @return type statistics, or null if not collected
   */
  public TypeStatistics getTypeStatistics(final String typeName) {
    return typeStatsCache.get(typeName);
  }

  /**
   * Returns all indexes defined on a specific type.
   *
   * @param typeName the type name
   * @return list of index statistics, empty list if none exist
   */
  public List<IndexStatistics> getIndexesForType(final String typeName) {
    return indexStatsCache.getOrDefault(typeName, new ArrayList<>());
  }

  /**
   * The Cypher TEXT indexes a type can be searched with, its supertypes' included (issue #13472). They are not in
   * {@link #getIndexesForType}: a TEXT index holds the trigrams of a value, so it answers no seek and no range.
   *
   * @param typeName the type name
   * @return the TEXT indexes, empty when there is none
   */
  public List<IndexStatistics> getTextIndexesForType(final String typeName) {
    return textIndexStatsCache.getOrDefault(typeName, List.of());
  }

  /**
   * Finds an index that can be used for the given property on a type.
   * Returns the most selective index (unique > non-unique).
   *
   * @param typeName the type name
   * @param propertyName the property name
   * @return index statistics, or null if no suitable index exists
   */
  public IndexStatistics findIndexForProperty(final String typeName, final String propertyName) {
    final List<IndexStatistics> indexes = getIndexesForType(typeName);

    IndexStatistics bestIndex = null;
    for (final IndexStatistics index : indexes) {
      if (index.canBeUsedForProperty(propertyName)) {
        // Prefer unique indexes (more selective)
        if (bestIndex == null || (index.isUnique() && !bestIndex.isUnique())) {
          bestIndex = index;
        }
      }
    }

    return bestIndex;
  }

  /**
   * Checks if an index exists for the given property on a type.
   *
   * @param typeName the type name
   * @param propertyName the property name
   * @return true if an index exists
   */
  public boolean hasIndexForProperty(final String typeName, final String propertyName) {
    return findIndexForProperty(typeName, propertyName) != null;
  }

  /**
   * The rows one value of the first {@code boundColumns} columns of an index is expected to find (issues #13267, #13272): one for
   * a unique index bound by its whole key, otherwise the longest run of equal keys in the first and in the last
   * {@value #KEY_SAMPLE_LIMIT} entries of the index, so that a column of one value ({@code group_id}) reads as its type and a
   * column of distinct values ({@code uuid}) as one row. The longest run, not the mean, so that a skewed key is not hidden.
   * <p>
   * An index that cannot be walked in key order (hash), or that cannot be read, keeps the heuristic of a tenth of the type per
   * bound column.
   *
   * @param indexName    the index sought
   * @param boundColumns the leading key columns the seek binds
   * @param typeCount    the records of the type sought, the upper bound of the answer
   *
   * @return the estimated rows, at least 1
   */
  public long estimateRowsPerKey(final String indexName, final int boundColumns, final long typeCount) {
    long rows = -1L;
    if (database != null && indexName != null)
      try {
        rows = rowsPerKey(indexName, boundColumns);
      } catch (final IndexException | SecurityException e) {
        // dropped or rebuilt by a concurrent DDL, or not readable by this user: the heuristic below
      }
    if (rows < 0)
      rows = (long) (typeCount * Math.max(0.001, Math.pow(CostModel.SELECTIVITY_EQUALITY, boundColumns)));
    return Math.max(1L, Math.min(rows, typeCount));
  }

  private long rowsPerKey(final String indexName, final int boundColumns) {
    final Schema schema = database.getSchema();
    if (!(SchemaIndexes.findByName(schema, indexName) instanceof TypeIndex index) || !index.isReadyForQueries())
      return -1L;
    if (index.isUnique() && boundColumns >= index.getPropertyNames().size())
      return 1L;
    if (!index.supportsOrderedIterations())
      return -1L;

    final long recordCount = database.countType(index.getTypeName(), true);
    // the type and the properties too: an index dropped and created again under its name may be on others
    final String cacheKey = indexName + '@' + index.getTypeName() + index.getPropertyNames() + '/' + boundColumns;
    if (graphStatisticsCache != null) {
      final long cached = graphStatisticsCache.getRowsPerKey(cacheKey, recordCount);
      if (cached >= 0)
        return cached;
    }

    // A REPEATABLE_READ transaction keeps what it reads: the pages of a sample taken to plan a statement are not part of its
    // snapshot, so they are released, and those its statements pinned before are kept
    final TransactionContext tx = database.getTransactionIfExists();
    final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
    final long rows;
    try {
      rows = sampleRowsPerKey(index, boundColumns, recordCount);
    } finally {
      if (tx != null) {
        tx.releasePinsSince(mark);
        tx.endPinRecording(mark);
      }
    }
    // a sample that read the uncommitted entries of this transaction is not for the others, which may never see them
    if (graphStatisticsCache != null && (tx == null || !tx.isActive() || tx.hasChangedNothing()))
      graphStatisticsCache.putRowsPerKey(cacheKey, rows, recordCount);
    return rows;
  }

  private static long sampleRowsPerKey(final TypeIndex index, final int columns, final long recordCount) {
    final KeySample head = sampleKeys(index.iterator(true), columns);
    if (head.read < KEY_SAMPLE_LIMIT)
      // the whole index was read
      return head.longestRun;

    final KeySample tail = sampleKeys(index.iterator(false), columns);
    final long longest = Math.max(head.longestRun, tail.longestRun);
    if (longest < KEY_SAMPLE_LIMIT)
      return longest;
    // A key filled a sample, so its size is unknown: every record when it is the key at both ends of the index, otherwise no
    // less than the heuristic for an unsampled key
    if (head.longestRun == head.read && tail.longestRun == tail.read && Arrays.deepEquals(head.lastKey, tail.lastKey))
      return recordCount;
    return Math.max(longest, (long) (recordCount * CostModel.SELECTIVITY_EQUALITY));
  }

  private static KeySample sampleKeys(final IndexCursor cursor, final int columns) {
    int read = 0;
    int run = 0;
    int longestRun = 0;
    Object[] lastKey = null;
    try {
      while (read < KEY_SAMPLE_LIMIT && cursor.hasNext()) {
        // null at the tail of a walk whose remaining keys are all deleted
        if (cursor.next() == null)
          continue;
        final Object[] keys = cursor.getKeys();
        final Object[] key = Arrays.copyOf(keys, Math.min(columns, keys.length));
        run = lastKey != null && Arrays.deepEquals(lastKey, key) ? run + 1 : 1;
        longestRun = Math.max(longestRun, run);
        lastKey = key;
        ++read;
      }
    } finally {
      cursor.close();
    }
    return new KeySample(read, longestRun, lastKey);
  }

  private record KeySample(int read, int longestRun, Object[] lastKey) {
  }

  /**
   * Returns the cardinality (row count) for a specific type.
   *
   * @param typeName the type name
   * @return cardinality, or 0 if statistics not collected
   */
  public long getCardinality(final String typeName) {
    final TypeStatistics stats = getTypeStatistics(typeName);
    return stats != null ? stats.getRecordCount() : 0L;
  }

  /**
   * The number of records a scan of a node pattern's label constraint will visit: the sum over exactly the types
   * {@link Labels#matchingVertexTypes} selects, counted non-polymorphically the same way the scan walks them, so no
   * subtype is charged twice.
   * <p>
   * A label disjunction used to be costed as if only its first alternative existed (issue #6363), because the anchor
   * estimate came from a single-label lookup while the operator scanned every type any alternative accepted. The
   * under-estimate made a disjunction look like the cheapest side to drive a join from.
   * <p>
   * The counts are the engine's cached O(1) bucket counts and are read directly rather than through
   * {@link #getTypeStatistics}: a matching subtype need not be named in the query, so it need not have been collected.
   *
   * @param labels      the labels written on the pattern
   * @param disjunction whether the labels were written as alternatives ({@code A|B}) rather than as a conjunction
   *
   * @return the total record count across the scanned types, 0 when nothing in the schema can match
   */
  public long getMatchingVertexCardinality(final List<String> labels, final boolean disjunction) {
    if (database == null)
      return 0L;
    long total = 0;
    for (final DocumentType type : Labels.matchingVertexTypes(database.getSchema(), labels, disjunction))
      total += database.countType(type.getName(), false);
    return total;
  }

  /**
   * The number of vertices a scan of a node pattern with no label visits, over the types the current user may read. A type the user
   * may not read, in whole or in part, is left out: the statement does not name it, so its planning must not be refused for it.
   */
  public long getReadableVertexCardinality() {
    if (database == null)
      return 0L;
    estimatedForItsUser = true;
    long total = 0;
    for (final DocumentType type : database.getSchema().getTypes())
      if (type instanceof VertexType && SecurityHelper.isReadable(database, type))
        try {
          total += database.countType(type.getName(), false);
        } catch (final SecurityException e) {
          // readable in part only: one of its buckets refuses the count
        }
    return total;
  }

  /**
   * Whether an estimate was made over the vertex types the current user may read, so that a user who may read others can be given
   * another plan for the same statement.
   */
  public boolean isEstimatedForItsUser() {
    return estimatedForItsUser;
  }

  /**
   * What the indexes answer of a lookup over every vertex type.
   *
   * @param indexes      the indexes sought
   * @param rowsPerValue the vertices one value is expected to find in them
   * @param walked       the vertices of the types no index covers, read one by one
   */
  public record MultiTypeCover(int indexes, double rowsPerValue, long walked) {
  }

  /**
   * How much of the graph a node pattern with no label can look up by key (#15730), or null when no index answers it for any type.
   * An index declared on a super type covers the vertices of the types under it. An estimate for the choice of the plan only: which
   * index answers which bucket is decided when the query runs.
   * <p>
   * A type the user may not read that no index covers counts as walked, by one vertex, as its size is not theirs to know. A plan
   * chosen by this estimate is shared only by the users who may read every vertex type, see {@link #isEstimatedForItsUser()}.
   *
   * @param answers whether an index whose whole key is these properties, of these key types, answers the lookup
   */
  public MultiTypeCover coverOfEveryVertexType(final BiPredicate<List<String>, Type[]> answers) {
    return coverOfVertexTypes(List.of(), false, answers);
  }

  /**
   * {@link #coverOfEveryVertexType} over the vertex types a node pattern's labels select (#15778): every type for no label, the types
   * of any of the labels for a disjunction ({@code A|B}).
   *
   * @param labels      the labels written on the pattern
   * @param disjunction whether the labels were written as alternatives
   */
  public MultiTypeCover coverOfVertexTypes(final List<String> labels, final boolean disjunction,
      final BiPredicate<List<String>, Type[]> answers) {
    if (database == null)
      return null;
    estimatedForItsUser = true;
    final Set<TypeIndex> sought = Collections.newSetFromMap(new IdentityHashMap<>());
    double rowsPerValue = 0;
    long walked = 0L;
    for (final DocumentType type : database.getSchema().getTypes()) {
      if (!(type instanceof VertexType) || !Labels.matches(type, labels, disjunction))
        continue;
      long count = -1;
      if (SecurityHelper.isReadable(database, type))
        try {
          count = database.countType(type.getName(), false);
        } catch (final SecurityException e) {
          // readable in part only: one of its buckets refuses the count
        }
      final TypeIndex index = indexAnswering(type, answers);
      if (index == null)
        walked += count < 0 ? 1 : count;
      else if (count >= 0) {
        final boolean first = sought.add(index);
        // an index inherited by several types holds the entries of all of them, so it is counted once
        if (first)
          rowsPerValue += index.isUnique() ? 1 :
              estimateRowsPerKey(index.getName(), index.getPropertyNames().size(), indexedRecords(index, count));
      }
    }
    return sought.isEmpty() ? null : new MultiTypeCover(sought.size(), rowsPerValue, walked);
  }

  /** The records of the type an index is declared on, or {@code otherwise} when this user may not count them all. */
  public long indexedRecords(final TypeIndex index, final long otherwise) {
    try {
      return database.countType(index.getTypeName(), true);
    } catch (final SecurityException e) {
      return otherwise;
    }
  }

  private static TypeIndex indexAnswering(final DocumentType type, final BiPredicate<List<String>, Type[]> answers) {
    TypeIndex best = null;
    for (final TypeIndex index : type.getAllIndexes(true))
      try {
        if (!index.isReadyForQueries())
          continue;
        final List<String> properties = WithoutKeyIndexes.keyPropertiesOf(index);
        final Type[] keyTypes = index.getKeyTypes();
        if (properties != null && !properties.isEmpty() && keyTypes != null && keyTypes.length >= properties.size()
            && answers.test(properties, keyTypes) && (best == null || index.isUnique() && !best.isUnique()))
          best = index;
      } catch (final IndexException e) {
        // dropped or rebuilt since it was listed: not a candidate
      }
    return best;
  }

  /**
   * The subset of {@link Labels#matchingVertexTypes} that has no ancestor also in that set - the minimal list of
   * types a POLYMORPHIC index seek can be issued against to cover a label disjunction exactly once (issue #6397).
   * <p>
   * {@code matches} propagates down the whole subtype chain: if a type is in the matching set, every one of its
   * subtypes matches too and is therefore already in the set as well. Seeking a root's own polymorphic index -
   * the same index {@link com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek} already uses for a
   * plain (non-disjunction) anchor - already reaches every listed descendant of that root, so the roots alone
   * cover the whole disjunction without a caller having to visit a subtype a second time through its parent.
   * <p>
   * A type can have more than one root when it multiply-inherits from two accepted alternatives (a vertex type
   * declared {@code EXTENDS A, B} where a disjunction accepts both {@code A} and {@code B}): such a type's own
   * records are then reachable through both roots' polymorphic indexes, so a caller unioning the per-root seeks
   * must still de-duplicate by RID.
   *
   * @param labels      the labels written on the pattern
   * @param disjunction whether the labels were written as alternatives ({@code A|B}) rather than as a conjunction
   *
   * @return the root vertex types to seek, empty when nothing in the schema can match
   */
  public List<DocumentType> getMatchingVertexRootTypes(final List<String> labels, final boolean disjunction) {
    if (database == null)
      return List.of();

    return rootsOf(Labels.matchingVertexTypes(database.getSchema(), labels, disjunction));
  }

  /**
   * The names of the vertex types that carry a label of each of {@code groups}, without those with a supertype among them: for
   * {@code [A], [B]} the composite type {@code A~B}, and {@code A~B~C} beside it, which does not extend it.
   */
  public List<String> getVertexRootTypesOfAll(final List<List<String>> groups) {
    final List<DocumentType> matching = Labels.matchingVertexTypes(database.getSchema(), groups.getFirst(), true);
    for (final List<String> group : groups)
      matching.removeIf(type -> !Labels.matches(type, group, true));
    return rootsOf(matching).stream().map(DocumentType::getName).toList();
  }

  private static List<DocumentType> rootsOf(final List<DocumentType> matching) {
    final Set<DocumentType> matchingSet = new HashSet<>(matching);

    final List<DocumentType> roots = new ArrayList<>();
    for (final DocumentType type : matching)
      if (!hasAncestorIn(type, matchingSet))
        roots.add(type);
    return roots;
  }

  /**
   * Whether any of {@code type}'s supertypes, at any depth, is itself in {@code set}.
   */
  private static boolean hasAncestorIn(final DocumentType type, final Set<DocumentType> set) {
    // each type above once, whatever the number of paths that lead up to it, up to the first that is in the set
    return TypeHierarchy.anySuperType(type, set::contains);
  }

  /**
   * Calculates the average degree (edges per vertex) for a relationship type.
   * <p>
   * Formula: avgDegree = (2 * edgeCount) / (sourceVertexCount + targetVertexCount)
   * <p>
   * This represents how many edges, on average, each vertex has for this relationship type.
   * The factor of 2 accounts for both outgoing and incoming edges.
   *
   * @param relationshipType  name of the edge type
   * @param sourceVertexLabel label of source vertex type (optional, can be null)
   * @param targetVertexLabel label of target vertex type (optional, can be null)
   * @return estimated average degree, or 10.0 as fallback
   */
  public double getAverageDegree(
      final String relationshipType,
      final String sourceVertexLabel,
      final String targetVertexLabel) {
    return getAverageDegree(relationshipType, sourceVertexLabel == null ? List.of() : List.of(sourceVertexLabel),
        targetVertexLabel == null ? List.of() : List.of(targetVertexLabel));
  }

  /**
   * As {@link #getAverageDegree(String, String, String)}, for ends that may carry label alternatives ({@code (b:B|C)}): the vertices
   * of every alternative are counted, each once, so the estimate does not depend on the order they are written in (#15731).
   *
   * @param sourceLabels the alternatives of the source, empty for a node with no label
   * @param targetLabels the alternatives of the target, empty for a node with no label
   */
  public double getAverageDegree(final String relationshipType, final List<String> sourceLabels, final List<String> targetLabels) {
    // Check the per-query cache first
    final String cacheKey = relationshipType + ":" + labelsKey(sourceLabels) + ":" + labelsKey(targetLabels);
    if (averageDegreeCache.containsKey(cacheKey)) {
      return averageDegreeCache.get(cacheKey);
    }

    final Schema schema = database.getSchema();
    final boolean isEdgeType = schema.getTypeOrNull(relationshipType) instanceof EdgeType;

    // With no labelled end to count, the degree is taken over the vertices the user may read. The statistics cache is shared by every
    // user, so it holds only the one of those who may read them all
    final boolean overReadableVertices = isEdgeType && recordCount(sourceLabels) == 0 && recordCount(targetLabels) == 0;
    if (overReadableVertices)
      estimatedForItsUser = true;

    final double avgDegree;
    if (isEdgeType && graphStatisticsCache != null
        && (!overReadableVertices || SecurityHelper.canReadEveryVertexType(database))) {
      final long currentEdgeCount = database.countType(relationshipType, true);
      final long currentSourceCount = currentVertexTypeCount(sourceLabels);
      final long currentTargetCount = currentVertexTypeCount(targetLabels);
      final Double cached = graphStatisticsCache.getAverageDegree(cacheKey, currentEdgeCount, currentSourceCount, currentTargetCount);
      if (cached != null) {
        avgDegree = cached;
      } else {
        avgDegree = calculateAverageDegree(relationshipType, sourceLabels, targetLabels);
        graphStatisticsCache.putAverageDegree(cacheKey, avgDegree, currentEdgeCount, currentSourceCount, currentTargetCount);
      }
    } else {
      avgDegree = calculateAverageDegree(relationshipType, sourceLabels, targetLabels);
    }

    averageDegreeCache.put(cacheKey, avgDegree);
    return avgDegree;
  }

  /** The vertices of a node with these labels, as {@link #collectStatistics} counted them for a single one. 0 for none. */
  private long recordCount(final List<String> labels) {
    if (labels.size() > 1)
      return getMatchingVertexCardinality(labels, true);
    return labels.isEmpty() ? 0L : getCardinality(labels.getFirst());
  }

  /** The labels in the cache key of a degree: the same for the same alternatives in another order. */
  private static String labelsKey(final List<String> labels) {
    if (labels.size() > 1)
      return String.join("|", new TreeSet<>(labels));
    return labels.isEmpty() ? "null" : labels.getFirst();
  }

  /**
   * The number of relationships of a type one expansion reads from a vertex of {@code boundVertexLabel}: the edges of the type
   * over the vertices of that label, so a hop out of the one hub of a label that holds every edge of the type costs what it does,
   * where {@link #getAverageDegree} - the edges over both ends' vertices - gives a hub and a leaf the same degree (issue #13588: a tag
   * that holds most of the interest edges, and persons with 5 interests each, both have the mean degree 10).
   * <p>
   * Every edge of the type is taken to leave or reach a vertex of {@code boundLabels}; an undirected hop between two
   * vertices of the same labels reads each edge from both of them. Falls back to {@link #getAverageDegree} when the bound end has
   * no label or no vertex, and is at least 1 otherwise.
   *
   * @param relationshipType name of the edge type
   * @param boundLabels      the label alternatives of the vertex the expansion starts from, empty for a node with no label
   * @param farLabels        the label alternatives of the vertex it reaches, empty for a node with no label
   * @param undirected       whether the hop is written without a direction
   */
  public double getExpansionDegree(final String relationshipType, final List<String> boundLabels, final List<String> farLabels,
      final boolean undirected) {
    final String boundKey = labelsKey(boundLabels);
    final String farKey = labelsKey(farLabels);
    final String cacheKey = "from:" + relationshipType + ":" + boundKey + ":" + farKey + ":" + undirected;
    final Double cached = averageDegreeCache.get(cacheKey);
    if (cached != null)
      return cached;

    final double degree;
    final long bound = currentVertexTypeCount(boundLabels);
    if (bound == 0 || !(database.getSchema().getTypeOrNull(relationshipType) instanceof EdgeType))
      degree = getAverageDegree(relationshipType, boundLabels, farLabels);
    else {
      final long edges = database.countType(relationshipType, true);
      final double reads = undirected && boundKey.equals(farKey) ? 2.0 : 1.0;
      degree = edges == 0 ? 0.0 : Math.max(1.0, reads * edges / bound);
    }
    averageDegreeCache.put(cacheKey, degree);
    return degree;
  }

  /**
   * Calculates average degree for a relationship type.
   */
  private double calculateAverageDegree(
      final String relationshipType,
      final List<String> sourceLabels,
      final List<String> targetLabels) {

    final Schema schema = database.getSchema();

    // Get edge type statistics
    if (!(schema.getTypeOrNull(relationshipType) instanceof EdgeType))
      return 10.0; // Fallback: no edge type found

    final long edgeCount = database.countType(relationshipType, true);
    if (edgeCount == 0) {
      return 0.0; // No edges exist
    }

    // Get vertex counts
    final long sourceVertexCount = recordCount(sourceLabels);
    final long targetVertexCount = recordCount(targetLabels);

    // If no vertex labels provided, estimate using all vertices
    if (sourceVertexCount == 0 && targetVertexCount == 0) {
      // Every vertex type is counted on its own buckets: a polymorphic count here would charge the vertices of a subtype once more
      // for each of its ancestors. The statement names none of them, so a type the user may not read must not refuse its planning
      final long totalVertexCount = getReadableVertexCardinality();

      if (totalVertexCount == 0) {
        return 10.0; // Fallback: no vertices
      }

      // Average degree = edges / vertices (simplified estimate)
      return (double) edgeCount / totalVertexCount;
    }

    // Calculate average degree with specific vertex types
    // Formula: (2 * edgeCount) / (sourceCount + targetCount)
    // Factor of 2 because each edge contributes to degree of both vertices
    final long totalVertexCount = sourceVertexCount + targetVertexCount;
    if (totalVertexCount == 0) {
      return 10.0; // Fallback
    }

    final double avgDegree = (2.0 * edgeCount) / totalVertexCount;

    // Clamp to reasonable range (at least 1, at most 1000)
    return Math.max(1.0, Math.min(avgDegree, 1000.0));
  }

  /**
   * Estimates the mean number of parallel edges joining a connected pair of vertices for an edge type,
   * sampled from a bounded prefix of the type instead of a full scan.
   * <p>
   * A result of 1.0 means the type behaves like a simple graph: at most one edge per (source, target)
   * pair, so a hop bound at both ends filters rather than multiplies. A result above 1.0 means the type
   * is a multigraph - connected pairs are typically joined by more than one edge - which a bound-target
   * hop's cardinality estimate must scale by rather than ignore.
   * <p>
   * When a covering {@link GraphTraversalProvider} answers this exactly (see
   * {@link #exactMeanFromTraversalProvider}), the result is cached under the current edge-type record
   * count the same as a sampled value would be. If the provider's own data lags committed edges (a stale
   * but still-{@code isReady} view outside the guarded delta-overlay window), the cached "exact" value can
   * itself be a hair stale until the edge count next changes. Acceptable for a cost-model estimate.
   *
   * @param edgeType the edge type name
   * @return estimated mean edges per connected pair, at least 1.0; 1.0 as fallback when the type is
   *         unknown, is not an edge type, or has no edges
   */
  public double getMeanEdgesPerConnectedPair(final String edgeType) {
    if (meanEdgesPerConnectedPairCache.containsKey(edgeType))
      return meanEdgesPerConnectedPairCache.get(edgeType);

    final Schema schema = database.getSchema();
    final boolean isEdgeType = schema.getTypeOrNull(edgeType) instanceof EdgeType;

    final double mean;
    if (isEdgeType && graphStatisticsCache != null) {
      final long currentEdgeCount = database.countType(edgeType, true);
      final Double cached = graphStatisticsCache.getMeanEdgesPerConnectedPair(edgeType, currentEdgeCount);
      if (cached != null) {
        mean = cached;
      } else {
        mean = exactMeanFromTraversalProvider(edgeType).orElseGet(() -> calculateMeanEdgesPerConnectedPair(edgeType));
        graphStatisticsCache.putMeanEdgesPerConnectedPair(edgeType, mean, currentEdgeCount);
      }
    } else {
      mean = calculateMeanEdgesPerConnectedPair(edgeType);
    }

    meanEdgesPerConnectedPairCache.put(edgeType, mean);
    return mean;
  }

  /**
   * Returns the current O(1) record count for a vertex type, or 0 if the label is null, does not exist,
   * or is not a vertex type. Used only as a {@link GraphStatisticsCache} generation stamp for
   * {@link #getAverageDegree} - deliberately independent of whether {@link #collectStatistics} has
   * populated {@link #typeStatsCache} for this query, since the shared cache must detect a vertex-count
   * change regardless of what this particular query happened to collect.
   */
  private long currentVertexTypeCount(final List<String> labels) {
    if (labels.isEmpty())
      return 0;
    if (labels.size() > 1)
      return getMatchingVertexCardinality(labels, true);
    final String vertexLabel = labels.getFirst();
    final Schema schema = database.getSchema();
    if (!(schema.getTypeOrNull(vertexLabel) instanceof VertexType))
      return 0;
    return database.countType(vertexLabel, true);
  }

  /**
   * Checks whether a registered {@link GraphTraversalProvider} (e.g. a {@code GraphAnalyticalView})
   * covering this edge type can answer the multiplicity exactly, so the caller can skip the sample
   * entirely (#5834) instead of paying for it and then discovering a provider existed all along.
   */
  private OptionalDouble exactMeanFromTraversalProvider(final String edgeType) {
    final GraphTraversalProvider provider = GraphTraversalProviderRegistry.findProvider(database, edgeType);
    if (provider == null)
      return OptionalDouble.empty();
    final double exact = provider.getMeanEdgesPerConnectedPair(edgeType);
    return exact >= 0 ? OptionalDouble.of(exact) : OptionalDouble.empty();
  }

  /**
   * Calculates mean edges per connected pair by sampling edges of the type and counting how many
   * distinct (out, in) pairs they resolve to.
   * <p>
   * The sample is the first {@value #MULTIPLICITY_SAMPLE_LIMIT} edges in storage order (the type's own buckets, then its
   * subtypes'), not a uniform or reservoir sample - edges for one pair are often created (and therefore stored)
   * together, so a prefix can over- or under-represent multiplicity depending on where the cut
   * falls relative to that clustering. Acceptable for a cost-model heuristic; not a statistically
   * unbiased estimator.
   */
  private double calculateMeanEdgesPerConnectedPair(final String edgeType) {
    final Schema schema = database.getSchema();
    if (!(schema.getTypeOrNull(edgeType) instanceof EdgeType))
      return DEFAULT_MEAN_EDGES_PER_CONNECTED_PAIR;

    final Set<Map.Entry<RID, RID>> distinctPairs = new HashSet<>();
    long sampledEdges = 0;

    // Polymorphic, as [:E] is and as the edge count this estimate is cached under: an edge supertype whose edges all live in its
    // subtypes has an empty sample otherwise, and answers the 1.0 of a simple graph for a multigraph (issue #12280)
    for (final Iterator<Edge> it = database.<Edge>iterateType(edgeType, true); it.hasNext(); ) {
      final Edge edge = it.next();
      distinctPairs.add(Map.entry(edge.getOut(), edge.getIn()));
      if (++sampledEdges >= MULTIPLICITY_SAMPLE_LIMIT)
        break;
    }

    if (distinctPairs.isEmpty())
      return DEFAULT_MEAN_EDGES_PER_CONNECTED_PAIR;

    // mean is always >= 1.0 here: every sampled edge contributes to exactly one pair, so sampledEdges
    // can never be smaller than distinctPairs.size(). Only the upper clamp is needed.
    final double mean = (double) sampledEdges / distinctPairs.size();
    return Math.min(MAX_MEAN_EDGES_PER_CONNECTED_PAIR, mean);
  }

  /**
   * Clears all cached statistics.
   * Useful for testing or when schema changes.
   */
  public void clear() {
    typeStatsCache.clear();
    indexStatsCache.clear();
    textIndexStatsCache.clear();
    averageDegreeCache.clear();
    meanEdgesPerConnectedPairCache.clear();
  }

  @Override
  public String toString() {
    return "StatisticsProvider{" +
        "types=" + typeStatsCache.size() +
        ", indexes=" + indexStatsCache.values().stream().mapToInt(List::size).sum() +
        '}';
  }
}
