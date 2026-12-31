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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.sql.executor.AggregateRowEvaluator.Group;
import com.arcadedb.query.sql.executor.AggregateRowEvaluator.GroupByKey;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16012: a GROUP BY keeps, for each group, the values of the columns that are not a key, and charges them to the heap
 * budget with the key. 1,000 groups with a value of about 10 KB each hold about 10 MB; each key has 4 rows, so the values of
 * all the rows are about 40 MB. What a query is expected to hold is asserted as 8 to 14 MB: the 10 MB held once, less the part a query
 * holds without a reservation, plus the chunks it reserves ahead, and under the 20 MB of values charged twice.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class GroupByColumnHeapBudgetTest extends TestHelper {
  private static final long MB     = 1024L * 1024;
  private static final int  GROUPS = 1_000;
  private static final int  COPIES = 4;

  private final int  defaultExchangeMinGroups = AggregateProjectionCalculationStep.exchangeMinGroups;
  private final long budgetMb                 = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValueAsLong();

  @Override
  protected void beginTest() {
    // ONE UNIT PER BUCKET, SO 2 TO 4 WORKERS WHATEVER THE CORES
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 0);
    database.getSchema().createDocumentType("T", 4);
    final String padding = "x".repeat(10_000);
    for (int copy = 0; copy < COPIES; copy++) {
      final int c = copy;
      database.transaction(() -> {
        for (int g = 0; g < GROUPS; g++)
          database.newDocument("T").set("g", g, "id", c * GROUPS + g, "big", padding + g, "v", c).save();
      });
    }
  }

  @BeforeEach
  void noReservationLeft() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }

  @AfterEach
  void restoreSettings() {
    AggregateProjectionCalculationStep.exchangeMinGroups = defaultExchangeMinGroups;
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMb);
  }

  @Test
  void sequentialGroupByChargesTheColumnsThatAreNotAKey() {
    setParallel(false);
    assertThat(reservedWhileServing("SELECT g, big FROM T GROUP BY g")).isBetween(8 * MB, 14 * MB);
    assertThat(reservedWhileServing("SELECT g, big, count(*) AS n FROM T GROUP BY g")).isBetween(8 * MB, 14 * MB);
  }

  @Test
  void aColumnThatIsAKeyIsChargedOnce() {
    for (final boolean parallel : new boolean[] { false, true }) {
      setParallel(parallel);
      for (final String query : new String[] { "SELECT big FROM T GROUP BY big", "SELECT big, count(*) AS n FROM T GROUP BY big",
          "SELECT v, big, sum(id) AS n FROM T GROUP BY big" })
        assertThat(reservedWhileServing(query)).as("%s, parallel %s", query, parallel).isBetween(8 * MB, 14 * MB);
    }
  }

  @Test
  void parallelGroupByChargesTheColumnsThatAreNotAKey() {
    for (final int exchangeMinGroups : new int[] { defaultExchangeMinGroups, 1 }) {
      AggregateProjectionCalculationStep.exchangeMinGroups = exchangeMinGroups;
      assertThat(reservedWhileServing("SELECT g, big, count(*) AS n FROM T GROUP BY g")).as("exchange from %d groups",
          exchangeMinGroups).isBetween(8 * MB, 14 * MB);
    }
  }

  /** Every way the groups are aggregated is refused by a budget the column values do not fit, by the GROUP BY itself. */
  @Test
  void aBudgetTheColumnsDoNotFitRefusesTheGroupBy() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(4L);
    for (final String query : new String[] { "SELECT g, big, count(*) AS n FROM T GROUP BY g",
        // THE COLUMN OF THE SORT KEY, WHICH IS NOT PROJECTED
        "SELECT g, count(*) AS n FROM T GROUP BY g ORDER BY big" }) {
      setParallel(false);
      assertRefused(query);
      setParallel(true);
      assertRefused(query);
      AggregateProjectionCalculationStep.exchangeMinGroups = 1;
      assertRefused(query);
      AggregateProjectionCalculationStep.exchangeMinGroups = defaultExchangeMinGroups;
    }
  }

  /**
   * The rows of a key are read by several workers: a budget the groups fit once, but the values of every row do not, is enough
   * only when what was charged for a duplicate is given back as its worker flushes it or the exchange meets it again.
   */
  @Test
  void theColumnsOfDuplicateGroupsAreGivenBack() {
    final String query = "SELECT g, id, big, count(*) AS n, sum(v) AS s FROM T GROUP BY g";
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0L);
    setParallel(false);
    final List<String> expected = rows(query, null);
    assertThat(expected).hasSize(GROUPS);

    setParallel(true);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(28L);
    for (final int exchangeMinGroups : new int[] { defaultExchangeMinGroups, 1 }) {
      AggregateProjectionCalculationStep.exchangeMinGroups = exchangeMinGroups;
      final StringBuilder plan = new StringBuilder();
      assertThat(rows(query, plan)).as("exchange from %d groups", exchangeMinGroups).isEqualTo(expected);
      assertThat(plan.toString()).contains("CALCULATE AGGREGATE PROJECTIONS (parallel:");
      if (exchangeMinGroups == 1)
        assertThat(plan.toString()).contains("groups by key exchange");
      assertThat(QueryHeapBudget.getReservedBytes()).as("everything the query held is given back").isZero();
    }
  }

  /** The same large list held by every group is in memory once, and charged once. */
  @Test
  void aListSharedByEveryGroupIsChargedOnce() {
    final String list = "[" + "'0123456789012345678901234567890123456789',".repeat(999) + "'x']";
    setParallel(false);
    // ABOUT 90 KB FOR THE LIST: 90 MB IF EVERY GROUP WERE CHARGED FOR IT
    assertThat(reservedWhileServing("SELECT g, $l AS l FROM T LET $l = " + list + " GROUP BY g")).isLessThan(4 * MB);
  }

  @Test
  void aGroupHoldsItsKeysAndTheOtherColumnsOnce() {
    final String key = "a key";
    final Object[] keyValues = { 1L, key };
    final GroupByKey groupKey = new GroupByKey(keyValues);

    final Group keysOnly = new Group(keyValues, groupKey, new Object[] { key, 1, null, 2.5D, true }, new AggregationContext[0], 10L);
    assertThat(keysOnly.heldValues()).as("keys, numbers, booleans and nulls add nothing").isSameAs(keyValues);

    final Group group = new Group(keyValues, groupKey, new Object[] { "x", key, "y" }, new AggregationContext[0], 10L);
    assertThat(group.heldValues()).containsExactly(keyValues, new Object[] { "x", "y" });

    // THE EARLIER ROW HAS ITS OWN COPY OF THE KEY: THE GROUP KEEPS ONE
    group.merge(new Group(new Object[] { 1L, "a key" }, groupKey, new Object[] { "z", new String(key), null }, new AggregationContext[0],
        5L));
    assertThat(group.firstSeen).isEqualTo(5L);
    assertThat(group.columnValues[1]).isSameAs(key);
    assertThat(group.heldValues()).containsExactly(keyValues, new Object[] { "z" });
  }

  private void setParallel(final boolean parallel) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, parallel);
  }

  private void assertRefused(final String query) {
    assertThatThrownBy(() -> rows(query, null)).as(query).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("GROUP BY").hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThat(QueryHeapBudget.getReservedBytes()).as("everything the refused query held is given back").isZero();
  }

  /** What the query holds of the budget once the aggregation is over and its groups are being served. */
  private long reservedWhileServing(final String query) {
    final long reserved;
    try (final ResultSet rs = database.query("sql", query)) {
      assertThat(rs.hasNext()).isTrue();
      rs.next();
      reserved = QueryHeapBudget.getReservedBytes();
    }
    assertThat(QueryHeapBudget.getReservedBytes()).as("everything the query held is given back").isZero();
    return reserved;
  }

  private List<String> rows(final String query, final StringBuilder plan) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        rows.add(rs.next().toJSON().toString());
      if (plan != null)
        plan.append(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2));
    }
    return rows;
  }
}
