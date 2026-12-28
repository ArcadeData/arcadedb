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
package com.arcadedb.engine.timeseries;

import com.arcadedb.query.sql.executor.HeapEstimator;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * A multi-column aggregation grouped by the values of one or more TAG columns and, within each group, bucketed by time
 * (issue #9489): one {@link MultiColumnAggregationResult} per distinct tag combination.
 * <p>
 * Every group shares the bucket window of the query, so a group's result is exactly what
 * {@link TimeSeriesEngine#aggregateMulti} would have answered for the samples of that combination alone, and two
 * partial results of the same query (one per shard) can be merged group by group.
 * <p>
 * A group's buckets are pre-allocated as a flat array only when the window is small: that array is paid for per group,
 * and a query grouping a thousand series over a year of one-minute buckets would otherwise allocate gigabytes of
 * empty slots to answer a handful of rows per series.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class GroupedAggregationResult {
  /** The largest bucket window a group still gets as a flat array. */
  static final int MAX_FLAT_WINDOW_PER_GROUP = 8_192;
  /**
   * The most flat-array slots (groups x window) ONE result pre-allocates. A slot costs 17 bytes before anything is accumulated in
   * it, so the per-group limit alone would let a thousand groups reserve hundreds of megabytes. Groups past the budget fall back
   * to map mode, which pays only for the buckets they hold. A multi-shard query holds one result per shard, so its worst case is
   * the shard count times this.
   */
  static final long MAX_FLAT_SLOTS = 2_000_000L;
  /** What a group takes beside its tag values and its buckets: its entry, its key and its result object. */
  private static final int GROUP_BYTES = 256;

  private final List<MultiColumnAggregationRequest>         requests;
  private final long                                        firstBucket;
  private final long                                        bucketIntervalMs;
  private final int                                         window;
  // per request, whether it is exact (issues #9718, #9720): every group's result is built with it
  private final boolean[]                                   exact;
  private final Map<GroupKey, MultiColumnAggregationResult> groups = new LinkedHashMap<>();
  private final GroupKey                                    probe  = new GroupKey();
  private       int                                         bucketCeiling;
  private       TimeSeriesReadBounds.Account                account;

  /**
   * @param window the number of buckets of the query window, {@code 0} when it is unknown or the query is not bucketed
   *               by time; a window too wide for a flat array per group makes every group a map-mode result
   */
  GroupedAggregationResult(final List<MultiColumnAggregationRequest> requests, final long firstBucket, final long bucketIntervalMs,
      final int window) {
    this(requests, firstBucket, bucketIntervalMs, window, null);
  }

  /**
   * @param exact per request, whether it is exact (see {@link MultiColumnAggregationResult}); {@code null} for none
   */
  GroupedAggregationResult(final List<MultiColumnAggregationRequest> requests, final long firstBucket, final long bucketIntervalMs,
      final int window, final boolean[] exact) {
    this.requests = requests;
    this.firstBucket = firstBucket;
    this.bucketIntervalMs = bucketIntervalMs;
    this.window = window > 0 && window <= MAX_FLAT_WINDOW_PER_GROUP ? window : 0;
    this.exact = exact;
  }

  /**
   * The tag values of one group, in the order the query listed the grouping columns. A lookup reuses one mutable instance
   * ({@link #probe}) instead of allocating a key per row; only a group that is new is stored under a key of its own.
   */
  private static final class GroupKey {
    private String[] values;
    private int      hash;

    GroupKey set(final String[] values) {
      this.values = values;
      this.hash = Arrays.hashCode(values);
      return this;
    }

    @Override
    public boolean equals(final Object o) {
      return o instanceof GroupKey other && Arrays.equals(values, other.values);
    }

    @Override
    public int hashCode() {
      return hash;
    }
  }

  /**
   * The result of the group with these tag values, created on first use. The array is only read (copied when the group is
   * new), so a caller on a hot path can pass the same scratch array for every row. Not thread safe: one result is filled by
   * one thread, and partial results are merged afterwards.
   */
  MultiColumnAggregationResult groupFor(final String[] values) {
    MultiColumnAggregationResult result = groups.get(probe.set(values));
    if (result == null) {
      if (account != null)
        // The group itself; its buckets are charged as they are created
        account.charge(GROUP_BYTES + HeapEstimator.estimate(values));
      // Flat only while the groups so far still fit the slot budget; the first group to cross it, and every later one, is map mode
      result = window > 0 && (long) (groups.size() + 1) * window <= MAX_FLAT_SLOTS
          ? new MultiColumnAggregationResult(requests, firstBucket, bucketIntervalMs, window, exact)
          : new MultiColumnAggregationResult(requests, exact);
      result.setReadAccount(account);
      groups.put(new GroupKey().set(values.clone()), result);
    }
    return result;
  }

  /**
   * Per request, whether every group keeps it exact (see {@link MultiColumnAggregationResult}).
   */
  boolean[] exactFlags(final int requestCount) {
    final boolean[] flags = new boolean[requestCount];
    if (exact != null)
      for (int r = 0; r < requestCount && r < exact.length; r++)
        flags[r] = exact[r] && requests.get(r).type() != AggregationType.COUNT;
    return flags;
  }

  /** How many distinct tag combinations were seen. */
  public int getGroupCount() {
    return groups.size();
  }

  /**
   * The buckets of every group together, which is the number of rows the answer has.
   */
  public int getUsedBucketCount() {
    int total = 0;
    for (final MultiColumnAggregationResult group : groups.values())
      total += group.getUsedBucketCount();
    return total;
  }

  /** See {@link MultiColumnAggregationResult#setBucketCeiling(int)}: the ceiling bounds the rows of the whole answer. */
  void setBucketCeiling(final int bucketCeiling) {
    this.bucketCeiling = bucketCeiling;
  }

  /** See {@link MultiColumnAggregationResult#setReadAccount}: the groups and the buckets of every one of them go to one account. */
  void setReadAccount(final TimeSeriesReadBounds.Account account) {
    this.account = account;
  }

  TimeSeriesReadBounds.Account getReadAccount() {
    return account;
  }

  boolean isOverBucketCeiling() {
    return bucketCeiling > 0 && getUsedBucketCount() > bucketCeiling;
  }

  void finalizeAvg() {
    for (final MultiColumnAggregationResult group : groups.values())
      group.finalizeAvg();
  }

  /** Folds another partial result of the same query in, group by group. */
  void mergeFrom(final GroupedAggregationResult other) {
    for (final Map.Entry<GroupKey, MultiColumnAggregationResult> entry : other.groups.entrySet()) {
      final MultiColumnAggregationResult mine = groups.get(entry.getKey());
      if (mine == null)
        groups.put(entry.getKey(), entry.getValue());
      else
        mine.mergeFrom(entry.getValue());
    }
  }

  /**
   * Visits the groups in the order they were first seen. {@code tagValues} is the group's tag combination as stored (the
   * text of each value), {@code buckets} its time-bucketed aggregates.
   */
  public void forEachGroup(final BiConsumer<String[], MultiColumnAggregationResult> visitor) {
    for (final Map.Entry<GroupKey, MultiColumnAggregationResult> entry : groups.entrySet())
      // a copy: the key's array is the group's identity and must not be changed from outside
      visitor.accept(entry.getKey().values.clone(), entry.getValue());
  }
}
