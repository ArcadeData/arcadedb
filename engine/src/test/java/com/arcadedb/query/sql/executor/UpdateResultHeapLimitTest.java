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
import com.arcadedb.exception.HeapLimitExceededException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rows a SQL UPDATE answers ({@code RETURN BEFORE} or {@code RETURN AFTER}) are all held in heap before the first one is
 * served, so they are counted against the element cap of one operation ({@code arcadedb.queryMaxHeapElementsAllowedPerOp}) and
 * their estimated bytes against the heap budget every query of the JVM shares ({@code arcadedb.queryMaxHeapRAM}), and given back
 * when the result set is closed.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class UpdateResultHeapLimitTest extends TestHelper {
  private static final int    ROWS          = 30;
  private static final long   LIMIT         = 10;
  private static final int    BIG_ROWS      = 3_000;
  private static final String FILLER        = "x".repeat(400);
  private static final long   BUDGET_MB     = 1L;
  private static final long   LOOP_BUDGET   = 16L;
  private static final String LIMIT_SETTING = GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey();

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("N");
    database.getSchema().createVertexType("P");
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newVertex("N").set("id", i).save();
      for (int i = 0; i < BIG_ROWS; i++)
        database.newVertex("P").set("id", i, "name", "name-%06d-%s".formatted(i, FILLER)).save();
    });
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, LIMIT);
  }

  @Test
  void theRowsAnUpdateAnswersCountAgainstTheElementLimit() {
    for (final String answer : new String[] { "AFTER", "BEFORE" })
      assertThatThrownBy(() -> drain("sql", "UPDATE N SET seen = true RETURN " + answer)).as(answer)
          .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(LIMIT_SETTING)
          .hasMessageContaining("(" + LIMIT + ")");
    assertThat(countOfSeen()).isZero();
  }

  @Test
  void anUpdateInAScriptCountsItsRowsAgainstTheElementLimit() {
    assertThatThrownBy(() -> drain("sqlscript", "UPDATE N SET seen = true RETURN AFTER;"))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(LIMIT_SETTING);
  }

  @Test
  void anUpdateAnsweringItsCountRunsPastTheElementLimit() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE N SET seen = true")) {
        assertThat(rs.next().<Number>getProperty("count").intValue()).isEqualTo(ROWS);
      }
    });
    assertThat(countOfSeen()).isEqualTo(ROWS);
  }

  @Test
  void theRowsOfAnUpdateAreHeldAgainstTheHeapBudgetUntilItsResultIsClosed() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);

    database.transaction(() -> {
      // The records the transaction updated stay reserved until it ends, what the answer held goes back when it is closed
      database.command("sql", "UPDATE P SET seen = true").close();
      final long heldByTransaction = QueryHeapBudget.getReservedBytes();
      final ResultSet rs = database.command("sql", "UPDATE P SET seen = true RETURN AFTER");
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(heldByTransaction);
      long rows = 0;
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
      assertThat(rows).isEqualTo(BIG_ROWS);
      rs.close();
      assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(heldByTransaction);
    });
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void anUpdateThatOutgrowsTheHeapBudgetIsRefusedAndGivesItsHeapBack() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_MB);

    assertThatThrownBy(() -> drain("sql", "UPDATE P SET seen = true RETURN AFTER"))
        .isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(countOfSeen()).isZero();
  }

  @Test
  void theUpdatesOfAScriptLoopDoNotAddUpAgainstTheHeapBudget() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(LOOP_BUDGET);

    // One answer fits the budget, the twelve of the loop together would not: each is given back once its line was run
    drain("sqlscript", "FOREACH ($i IN [1,2,3,4,5,6,7,8,9,10,11,12]) { UPDATE P SET round = $i RETURN AFTER; }");
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  private long countOfSeen() {
    return countOfSeen("N") + countOfSeen("P");
  }

  private long countOfSeen(final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + type + " WHERE seen = true")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private void drain(final String language, final String command) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command(language, command)) {
        while (rs.hasNext())
          rs.next();
      }
    });
  }
}
