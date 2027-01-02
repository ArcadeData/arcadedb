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

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Database-scoped cache for {@link StatisticsProvider}'s edge-multiplicity statistics
 * ({@code getMeanEdgesPerConnectedPair}, {@code getAverageDegree}), shared across queries.
 * <p>
 * The rows a key of an index holds are cached here too, and are kept while the record count stays within a tenth of the one they
 * were sampled at, as they are a ratio rather than a count.
 * <p>
 * {@link StatisticsProvider} is instantiated fresh per {@code CypherOptimizer}, so its own caches only
 * survive one query's planning - a hot query pattern re-samples the same edge type on every plan. This
 * cache lives one level up, on the database, so repeated planning of the same edge type reuses the
 * previously sampled (or CSR-exact) value.
 * <p>
 * Each entry is stamped with the record count(s) it depends on at the time it was computed. A read is a
 * hit only if the caller's current count(s) still match - any insert or delete since the entry was
 * cached is treated as a miss, forcing a fresh sample. A count that returns to its original value after
 * a balanced insert+delete is not detected and can serve a stale entry; this is an accepted heuristic-
 * cache tradeoff, since a stale entry degrades plan quality rather than query correctness, and it reuses
 * the O(1) cached bucket counter that already backs {@code count(*)} rather than adding new event-
 * listener plumbing. Concurrent recompute-and-overwrite on a cache miss is intentional and harmless: the
 * underlying map is a {@link ConcurrentHashMap}, and the worst case of two threads racing a miss is a
 * redundant recompute, never a torn or inconsistent read.
 * <p>
 * One entry kind is not a heuristic: that no record of a type lacks a key ({@link #isNoRecordWithoutKey}) decides what a
 * statement returns, so it is stamped with the database's modification counter and the buckets of the type, not with a
 * record count, and the caller owns the conditions under which it may be stored and trusted. An entry is immutable and
 * says which state it was found in, so nothing done to the map while a read of the type runs can make a later lookup
 * wrong: {@link #clear()} or a full map only drop entries, and an entry stored after either is as true as before.
 */
public class GraphStatisticsCache {
  private record MultiplicityStat(double value, long edgeCount) {
  }

  // Average degree is a function of edge count AND both endpoint vertex counts (avgDegree = 2*edgeCount /
  // (sourceCount + targetCount)) - stamping on edge count alone would miss a vertex-only mutation (e.g.
  // bulk-loading vertices before wiring edges), which is common enough not to treat as a rare corner case.
  private record DegreeStat(double value, long edgeCount, long sourceVertexCount, long targetVertexCount) {
  }

  private record KeyStat(long rowsPerKey, long recordCount) {
  }

  private record NoRecordWithoutKey(long modificationCount, int[] bucketIds) {
  }

  /** The most types and keys remembered to hold no record without the key: past it the entries are dropped, as stale ones are never removed one by one. */
  public static final int MAX_NO_RECORD_WITHOUT_KEY = 1_024;

  private final Map<String, NoRecordWithoutKey> noRecordWithoutKeyCache = new ConcurrentHashMap<>();
  private final Map<String, KeyStat> rowsPerKeyCache = new ConcurrentHashMap<>();
  private final Map<String, MultiplicityStat> meanEdgesPerConnectedPairCache = new ConcurrentHashMap<>();
  private final Map<String, DegreeStat> averageDegreeCache = new ConcurrentHashMap<>();

  /**
   * @param edgeType         the edge type name
   * @param currentEdgeCount the edge type's current record count
   * @return the cached mean, or {@code null} if absent or stale (the edge count changed since it was cached)
   */
  public Double getMeanEdgesPerConnectedPair(final String edgeType, final long currentEdgeCount) {
    final MultiplicityStat entry = meanEdgesPerConnectedPairCache.get(edgeType);
    return entry != null && entry.edgeCount() == currentEdgeCount ? entry.value() : null;
  }

  public void putMeanEdgesPerConnectedPair(final String edgeType, final double value, final long currentEdgeCount) {
    meanEdgesPerConnectedPairCache.put(edgeType, new MultiplicityStat(value, currentEdgeCount));
  }

  /**
   * @param cacheKey            {@code relationshipType:sourceLabel:targetLabel}, matching {@link StatisticsProvider}'s key
   * @param currentEdgeCount    the relationship type's current record count
   * @param currentSourceCount  the source vertex type's current record count (0 if not applicable)
   * @param currentTargetCount  the target vertex type's current record count (0 if not applicable)
   * @return the cached average degree, or {@code null} if absent or stale
   */
  public Double getAverageDegree(final String cacheKey, final long currentEdgeCount, final long currentSourceCount,
      final long currentTargetCount) {
    final DegreeStat entry = averageDegreeCache.get(cacheKey);
    return entry != null
        && entry.edgeCount() == currentEdgeCount
        && entry.sourceVertexCount() == currentSourceCount
        && entry.targetVertexCount() == currentTargetCount
        ? entry.value() : null;
  }

  public void putAverageDegree(final String cacheKey, final double value, final long currentEdgeCount,
      final long currentSourceCount, final long currentTargetCount) {
    averageDegreeCache.put(cacheKey, new DegreeStat(value, currentEdgeCount, currentSourceCount, currentTargetCount));
  }

  /**
   * @param cacheKey    index name and number of bound key columns, matching {@link StatisticsProvider}'s key
   * @param recordCount the current record count of the type of the index
   * @return the cached rows per key, or -1 if absent or sampled at a record count more than a tenth away
   */
  public long getRowsPerKey(final String cacheKey, final long recordCount) {
    final KeyStat entry = rowsPerKeyCache.get(cacheKey);
    return entry != null && Math.abs(recordCount - entry.recordCount()) <= entry.recordCount() / 10 ? entry.rowsPerKey() : -1L;
  }

  public void putRowsPerKey(final String cacheKey, final long rowsPerKey, final long recordCount) {
    rowsPerKeyCache.put(cacheKey, new KeyStat(rowsPerKey, recordCount));
  }

  /**
   * Whether a read of every record of {@code typeName}, its subtypes included, found none without a value for {@code property}
   * while the database was in the state it is in now (issue #13524): the modification counter has not moved since, and the
   * type still has the same buckets, so no type was made a subtype of it or taken away in between.
   *
   * @param modificationCount the database's current {@code getModificationCount()}
   * @param bucketIds         the buckets of the type now, those of its subtypes included
   */
  public boolean isNoRecordWithoutKey(final String typeName, final String property, final long modificationCount,
      final List<Integer> bucketIds) {
    final NoRecordWithoutKey entry = noRecordWithoutKeyCache.get(noRecordWithoutKeyOf(typeName, property));
    if (entry == null || entry.modificationCount() != modificationCount || entry.bucketIds().length != bucketIds.size())
      return false;
    final int[] remembered = entry.bucketIds();
    for (int i = 0; i < remembered.length; i++)
      if (remembered[i] != bucketIds.get(i))
        return false;
    return true;
  }

  /**
   * Remembers that a read of every record of {@code typeName}, its subtypes included, found none without a value for
   * {@code property}. Only for a read that went through the whole type, saw the committed records and nothing else (no
   * transaction of its own with changes, no older snapshot, no listener that hides or rewrites records), was allowed to read
   * every bucket, and during which the modification counter stayed at {@code modificationCount}.
   *
   * @param bucketIds the buckets that were read
   */
  public void putNoRecordWithoutKey(final String typeName, final String property, final long modificationCount,
      final List<Integer> bucketIds) {
    final int[] buckets = new int[bucketIds.size()];
    for (int i = 0; i < buckets.length; i++)
      buckets[i] = bucketIds.get(i);
    // An entry of a count the database has left is dead weight: nothing removes it, so the map is emptied when it fills up
    if (noRecordWithoutKeyCache.size() >= MAX_NO_RECORD_WITHOUT_KEY)
      noRecordWithoutKeyCache.clear();
    noRecordWithoutKeyCache.put(noRecordWithoutKeyOf(typeName, property), new NoRecordWithoutKey(modificationCount, buckets));
  }

  private static String noRecordWithoutKeyOf(final String typeName, final String property) {
    // a type name holds no NUL
    return typeName + '\u0000' + property;
  }

  /**
   * Clears all cached statistics. Useful for testing.
   */
  public void clear() {
    noRecordWithoutKeyCache.clear();
    meanEdgesPerConnectedPairCache.clear();
    averageDegreeCache.clear();
    rowsPerKeyCache.clear();
  }

  public int size() {
    return meanEdgesPerConnectedPairCache.size() + averageDegreeCache.size() + rowsPerKeyCache.size() + noRecordWithoutKeyCache.size();
  }
}
