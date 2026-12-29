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
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalTimeSeriesType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rows and the buckets a SQL query over a TIMESERIES type holds in memory are charged to {@code arcadedb.queryMaxHeapRAM}, and
 * given back when the query ends. The upkeep of the type is not: it runs whatever the budget.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesReadHeapBudgetTest extends TestHelper {
  private static final int  ROWS     = 40_000;
  private static final long BUDGET   = 1L;
  private final        long budgetMb = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValueAsLong();

  @Override
  protected void beginTest() {
    for (final int shards : new int[] { 1, 3 }) {
      database.command("sql", "CREATE TIMESERIES TYPE S" + shards + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS " + shards);
      final long[] timestamps = new long[ROWS];
      final Object[] hosts = new Object[ROWS];
      final Object[] values = new Object[ROWS];
      for (int i = 0; i < ROWS; i++) {
        timestamps[i] = i * 1_000L;
        hosts[i] = "h" + i % 4;
        values[i] = (double) i;
      }
      database.transaction(() -> {
        try {
          engine(shards).appendSamples(timestamps, hosts, values);
        } catch (final Exception e) {
          throw new IllegalStateException(e);
        }
      });
    }
  }

  @BeforeEach
  void noReservationLeft() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }

  @AfterEach
  void restoreBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMb);
  }

  @Test
  void theRowsHeldByAScanAreCharged() {
    for (final int shards : new int[] { 1, 3 })
      for (final String query : new String[] { "SELECT FROM S" + shards, "SELECT FROM S" + shards + " ORDER BY ts DESC LIMIT 39000",
          "SELECT FROM S" + shards + " ORDER BY ts LIMIT 39000" })
        assertRefusedThenServed(query);
  }

  @Test
  void theBucketsHeldByAnAggregationAreCharged() throws Exception {
    final String aggregates = "avg(value) AS a, min(value) AS b, max(value) AS c, sum(value) AS d, count(*) AS e";
    for (final boolean compacted : new boolean[] { false, true })
      for (final int shards : new int[] { 1, 3 }) {
        if (compacted)
          engine(shards).compactAll();
        assertRefusedThenServed("SELECT ts.timeBucket('1s', ts) AS t, " + aggregates + " FROM S" + shards + " GROUP BY t");
        assertRefusedThenServed("SELECT ts.timeBucket('1s', ts) AS t, host, " + aggregates + " FROM S" + shards + " GROUP BY t, host");
      }
  }

  @Test
  void aReadThatHoldsLittleFitsASmallBudget() throws Exception {
    engine(1).compactAll();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET);
    assertThat(count("SELECT FROM S1 LIMIT 100")).isEqualTo(100);
    assertThat(count("SELECT avg(value) AS a FROM S1")).isEqualTo(1);
    assertThat(count("SELECT ts.timeBucket('1h', ts) AS t, avg(value) AS a FROM S1 GROUP BY t")).isEqualTo(12);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aQueryClosedHalfWayGivesBackWhatItHeld() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM S1")) {
      assertThat(rs.next().<Double>getProperty("value")).isEqualTo(0.0);
      assertThat(QueryHeapBudget.getReservedBytes()).isPositive();
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void theUpkeepIsNotCharged() throws Exception {
    final String create = "CREATE CONTINUOUS AGGREGATE perSecond AS SELECT ts.timeBucket('1s', ts) AS t, avg(value) AS a, sum(value) AS s "
        + "FROM S1 GROUP BY t";
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET);
    // The read passes, though the same query of a user is refused: what has no room is the transaction that writes its rows
    assertThatThrownBy(() -> database.command("sql", create)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining("The transaction is too large");
    assertThat(database.getSchema().existsType("perSecond")).isFalse();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    engine(1).compactAll();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMb);
    database.command("sql", create).close();

    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM perSecond")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(ROWS);
    }
    assertThat(count("SELECT FROM S1")).isEqualTo(ROWS);
  }

  private void assertRefusedThenServed(final String query) {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET);
    assertThatThrownBy(() -> count(query)).as(query).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining("time series read");
    assertThat(QueryHeapBudget.getReservedBytes()).as("given back by the refused %s", query).isZero();

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMb);
    assertThat(count(query)).as(query).isGreaterThanOrEqualTo(39_000);
    assertThat(QueryHeapBudget.getReservedBytes()).as("given back by the served %s", query).isZero();
  }

  private int count(final String query) {
    int rows = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
    }
    return rows;
  }

  private TimeSeriesEngine engine(final int shards) {
    return ((LocalTimeSeriesType) database.getSchema().getType("S" + shards)).getEngine();
  }
}
