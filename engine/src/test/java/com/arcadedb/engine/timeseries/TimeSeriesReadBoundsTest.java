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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.timeseries.promql.PromQLEvaluator;
import com.arcadedb.engine.timeseries.promql.PromQLParser;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.TimeSeriesQueryBounds;
import com.arcadedb.schema.LocalTimeSeriesType;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link TimeSeriesReadBounds} over every read of the engine: what each holds is charged and given back, and each ends with its time.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesReadBoundsTest extends TestHelper {
  private static final int  ROWS     = 40_000;
  private final        long budgetMb = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValueAsLong();

  @BeforeEach
  void noReservationLeft() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }

  @AfterEach
  void restoreBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMb);
  }

  @Test
  void everyReadEndsWithItsTime() throws Exception {
    for (final int shards : new int[] { 1, 3 }) {
      final TimeSeriesEngine engine = createType("Timed" + shards, shards);
      for (final boolean compacted : new boolean[] { false, true }) {
        if (compacted)
          engine.compactAll();
        for (final Map.Entry<String, BoundedRead> read : reads(engine).entrySet()) {
          // the bounds are the only difference between the read that ends and the one that does not
          try (final TimeSeriesQueryBounds unbounded = bounds(Long.MAX_VALUE)) {
            read.getValue().run(unbounded);
          }
          try (final TimeSeriesQueryBounds over = bounds(1L)) {
            final ThrowingCallable run = () -> read.getValue().run(over);
            assertThatThrownBy(run).as("%s, %d shard(s), compacted %s", read.getKey(), shards, compacted)
                .isInstanceOf(TimeoutException.class).hasMessageContaining("the time of the test");
          }
        }
      }
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void theNumberOfRequestsCountsInWhatTheBucketsTake() throws Exception {
    for (final int shards : new int[] { 1, 3 }) {
      final TimeSeriesEngine engine = createType("Wide" + shards, shards);
      for (final boolean compacted : new boolean[] { false, true }) {
        if (compacted)
          engine.compactAll();
        // 400 buckets hold 6 KB for each request, whatever the number of buckets a caller accepts
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(4L);
        try (final TimeSeriesQueryBounds bounds = bounds(Long.MAX_VALUE)) {
          assertThat(engine.aggregateMulti(0, Long.MAX_VALUE, requests(5), 100_000L, 0L, null, null, null,
              new AggregationLimits(1_000, bounds)).getBucketTimestamps())
              .hasSize(400);
        }
        try (final TimeSeriesQueryBounds bounds = bounds(Long.MAX_VALUE)) {
          assertThatThrownBy(
              () -> engine.aggregateMulti(0, Long.MAX_VALUE, requests(2_000), 100_000L, 0L, null, null, null,
                  new AggregationLimits(1_000, bounds)))
              .isInstanceOf(HeapLimitExceededException.class);
        }
        assertThat(QueryHeapBudget.getReservedBytes()).isZero();
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMb);
      }
    }
  }

  @Test
  void theDistinctValuesOfATagStayChargedUntilTheReadIsClosed() throws Exception {
    for (final int shards : new int[] { 1, 3 }) {
      final TimeSeriesEngine engine = createType("Distinct" + shards, shards, ROWS);
      for (final boolean compacted : new boolean[] { false, true }) {
        if (compacted)
          engine.compactAll();
        final Set<String> values = new HashSet<>();
        try (final TimeSeriesQueryBounds bounds = bounds(Long.MAX_VALUE)) {
          engine.collectDistinctTagValues("host", 0, Long.MAX_VALUE, values, null, bounds);
          assertThat(values).hasSize(ROWS);
          assertThat(QueryHeapBudget.getReservedBytes()).as("%d shard(s), compacted %s", shards, compacted).isGreaterThan(ROWS * 48L);
        }
        assertThat(QueryHeapBudget.getReservedBytes()).isZero();
      }

      // Compacted, the values come from the directory of the blocks and no row is read: they are all there is to charge
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
      try (final TimeSeriesQueryBounds bounds = bounds(Long.MAX_VALUE)) {
        assertThatThrownBy(() -> engine.collectDistinctTagValues("host", 0, Long.MAX_VALUE, new HashSet<>(), null, bounds))
            .isInstanceOf(HeapLimitExceededException.class);
      }
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMb);
    }
  }

  @Test
  void aRowHeldInPlaceOfAnotherIsChargedForItsOwnSize() {
    final Object[] small = { 1L, "h" };
    final Object[] large = { 0L, "h".repeat(2 * 1024 * 1024) };
    try (final TimeSeriesQueryBounds bounds = bounds(Long.MAX_VALUE)) {
      final TimeSeriesReadBounds.Account held = bounds.open();
      held.add(small);
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
      held.replace(small, large);
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(1024 * 1024);
      held.replace(large, small);
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    }
  }

  @Test
  void aBoundedReadAnswersWhatAnUnboundedOneDoes() throws Exception {
    final TimeSeriesEngine engine = createType("Same", 3);
    for (final boolean compacted : new boolean[] { false, true }) {
      if (compacted)
        engine.compactAll();
      try (final TimeSeriesQueryBounds bounds = bounds(Long.MAX_VALUE)) {
        assertThat(timestamps(engine.queryAscending(5_000, 900_000, null, null, 100, null, bounds)))
            .isEqualTo(timestamps(engine.queryAscending(5_000, 900_000, null, null, 100, null)));
        assertThat(timestamps(engine.queryDescending(5_000, 900_000, null, null, 100, null, bounds)))
            .isEqualTo(timestamps(engine.queryDescending(5_000, 900_000, null, null, 100, null)));
        final MultiColumnAggregationResult bounded = engine.aggregateMulti(0, Long.MAX_VALUE, requests(2), 60_000L, 0L, null, null, null,
            new AggregationLimits(0, bounds));
        final MultiColumnAggregationResult unbounded = engine.aggregateMulti(0, Long.MAX_VALUE, requests(2), 60_000L, null);
        assertThat(bounded.getBucketTimestamps()).isEqualTo(unbounded.getBucketTimestamps());
        for (final long bucket : unbounded.getBucketTimestamps())
          assertThat(bounded.getValue(bucket, 1)).isEqualTo(unbounded.getValue(bucket, 1));
      }
    }
  }

  @Test
  void theEarliestTimestampsAreKept() {
    final List<Long> unordered = List.of(30L, 10L, 20L);
    assertThat(TimeSeriesReadBounds.earliest(unordered, -1)).isSameAs(unordered);
    assertThat(TimeSeriesReadBounds.earliest(unordered, 3)).isSameAs(unordered);
    assertThat(TimeSeriesReadBounds.earliest(unordered, 2)).containsExactly(10L, 20L);
    assertThat(TimeSeriesReadBounds.earliest(unordered, 0)).isEmpty();
  }

  @FunctionalInterface
  private interface BoundedRead {
    void run(TimeSeriesQueryBounds bounds) throws Exception;
  }

  private Map<String, BoundedRead> reads(final TimeSeriesEngine engine) {
    final Map<String, BoundedRead> reads = new LinkedHashMap<>();
    final long to = Long.MAX_VALUE;
    reads.put("queryAscending", bounds -> engine.queryAscending(0, to, null, null, 10, null, bounds));
    reads.put("queryDescending", bounds -> engine.queryDescending(0, to, null, null, 10, null, bounds));
    reads.put("iterateQuery", bounds -> engine.iterateQuery(0, to, null, null, null, null, bounds).forEachRemaining(row -> {
    }));
    reads.put("forEachRow", bounds -> engine.forEachRow(0, to, null, null, null, row -> true, bounds));
    reads.put("forEachTagCombination", bounds -> engine.forEachTagCombination(0, to, new int[] { 0 }, null, row -> true, bounds));
    reads.put("collectDistinctTagValues", bounds -> engine.collectDistinctTagValues("host", 0, to, new HashSet<>(), null, bounds));
    reads.put("aggregateMulti",
        bounds -> engine.aggregateMulti(0, to, requests(2), 60_000L, 0L, null, null, null, new AggregationLimits(0, bounds)));
    reads.put("aggregateGrouped",
        bounds -> engine.aggregateGrouped(0, to, requests(2), 60_000L, 0L, new int[] { 0 }, null, null, null,
            new AggregationLimits(0, bounds)));
    reads.put("latest", bounds -> TimeSeriesGateway.latest(engine, null, null, bounds));
    // no type is read at all: the evaluation ends on its own
    reads.put("PromQL", bounds -> {
      final PromQLEvaluator evaluator = new PromQLEvaluator((DatabaseInternal) database);
      evaluator.setCommandContext(bounds.getContext(), bounds);
      evaluator.evaluateRange(new PromQLParser("1 + 1").parse(), 0, 10_000, 1_000);
    });
    return reads;
  }

  private static List<Long> timestamps(final List<Object[]> rows) {
    final List<Long> timestamps = new ArrayList<>(rows.size());
    for (final Object[] row : rows)
      timestamps.add((Long) row[0]);
    return timestamps;
  }

  private static List<MultiColumnAggregationRequest> requests(final int count) {
    final List<MultiColumnAggregationRequest> requests = new ArrayList<>(count);
    for (int i = 0; i < count; i++)
      requests.add(new MultiColumnAggregationRequest(2, i % 2 == 0 ? AggregationType.MAX : AggregationType.AVG, "a" + i));
    return requests;
  }

  private TimeSeriesQueryBounds bounds(final long deadline) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setCommandDeadline(deadline, "the time of the test");
    return TimeSeriesQueryBounds.forCommand(context);
  }

  private TimeSeriesEngine createType(final String name, final int shards) {
    return createType(name, shards, 4);
  }

  private TimeSeriesEngine createType(final String name, final int shards, final int hostCount) {
    database.command("sql", "CREATE TIMESERIES TYPE " + name + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS " + shards);
    final TimeSeriesEngine engine = ((LocalTimeSeriesType) database.getSchema().getType(name)).getEngine();
    final long[] timestamps = new long[ROWS];
    final Object[] hosts = new Object[ROWS];
    final Object[] values = new Object[ROWS];
    for (int i = 0; i < ROWS; i++) {
      timestamps[i] = i * 1_000L;
      hosts[i] = "h" + i % hostCount;
      values[i] = (double) i;
    }
    database.transaction(() -> {
      try {
        engine.appendSamples(timestamps, hosts, values);
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    });
    return engine;
  }
}
