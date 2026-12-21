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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The product of two inputs past the budget of its buffer, when it executes its right input again for each left row (#15778). */
class CartesianProductTest extends TestHelper {

  @Test
  void pastTheBudgetTheRightSideIsExecutedAgain() {
    for (final boolean rightFirst : new boolean[] { false, true }) {
      final List<String> buffered = run(rightFirst, 0L, false, null);
      assertThat(buffered).hasSize(15);

      final int[] executions = new int[1];
      final List<String> reexecuted = run(rightFirst, 3L, true, executions);
      assertThat(reexecuted).as("right first: %s", rightFirst).containsExactlyElementsOf(buffered);
      // once for the first left row, whose pass overflowed the buffer, and once again for each of the two later ones
      assertThat(executions[0]).as("right first: %s", rightFirst).isEqualTo(3);
    }
  }

  @Test
  void withoutTheModeThePastTheBudgetFails() {
    assertThatThrownBy(() -> run(false, 3L, false, null)).isInstanceOf(HeapLimitExceededException.class);
  }

  @Test
  void withinTheBudgetTheRightSideIsExecutedOnce() {
    for (final boolean rightFirst : new boolean[] { false, true }) {
      final int[] executions = new int[1];
      assertThat(run(rightFirst, 100L, true, executions)).as("right first: %s", rightFirst).hasSize(15);
      assertThat(executions[0]).as("right first: %s", rightFirst).isEqualTo(1);
    }
  }

  /** One left row past the budget: the rows the buffer could not hold are streamed to it, and the right side is read once (#15778). */
  @Test
  void oneLeftRowPastTheBudgetReadsTheRightSideOnce() {
    for (final boolean rightFirst : new boolean[] { false, true }) {
      final int[] executions = new int[1];
      assertThat(run(rightFirst, 1, 3L, true, executions)).as("right first: %s", rightFirst)
          .containsExactly("1-1", "1-2", "1-3", "1-4", "1-5");
      assertThat(executions[0]).as("right first: %s", rightFirst).isEqualTo(1);
    }
  }

  /**
   * A left side the planner knows holds one row: the right side is streamed to it, never buffered, so no budget of a buffer applies;
   * a second left row nobody expected is crossed with the right side executed again, and the rows stay the product's (#15778).
   */
  @Test
  void aLeftSideOfOneRowStreamsTheRightSide() {
    for (final boolean rightFirst : new boolean[] { false, true }) {
      final int[] executions = new int[1];
      assertThat(run(rightFirst, 1, 3L, true, true, executions)).as("right first: %s", rightFirst)
          .containsExactly("1-1", "1-2", "1-3", "1-4", "1-5");
      assertThat(executions[0]).as("right first: %s", rightFirst).isEqualTo(1);

      final List<String> buffered = run(rightFirst, 0L, false, null);
      assertThat(run(rightFirst, 3, 100L, true, true, executions)).as("right first: %s", rightFirst)
          .containsExactlyElementsOf(buffered);
      assertThat(executions[0]).as("right first: %s", rightFirst).isEqualTo(2);
    }
  }

  /**
   * The rows of a product of 3 left rows and 5 right rows, each as "left-right", with the left row pulled checked on every row: the
   * left side is never read ahead of the row being crossed.
   */
  private List<String> run(final boolean rightFirst, final long budget, final boolean reexecute, final int[] executions) {
    return run(rightFirst, 3, budget, reexecute, false, executions);
  }

  private List<String> run(final boolean rightFirst, final int leftRows, final long budget, final boolean reexecute,
      final int[] executions) {
    return run(rightFirst, leftRows, budget, reexecute, false, executions);
  }

  private List<String> run(final boolean rightFirst, final int leftRows, final long budget, final boolean reexecute,
      final boolean oneLeftRow, final int[] executions) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, budget);
    final ListRows left = new ListRows(rightFirst ? 10 : 1, values("l", leftRows));
    final ListRows right = new ListRows(rightFirst ? 1 : 10, values("r", 5));
    final CartesianProduct product = new CartesianProduct(left, right, 100, leftRows * 5L);
    product.setReexecuteRightPastBudget(reexecute);
    product.setOneLeftRow(oneLeftRow);

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = product.execute(context, 100)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final int l = row.getProperty("l");
        assertThat(left.pulled).isEqualTo(l);
        // nor asked whether a further row is there: a LIMIT met on this row must not drive the left side on (#15778)
        assertThat(left.asked).isEqualTo(l);
        rows.add(l + "-" + row.getProperty("r"));
      }
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP,
          GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getDefValue());
    }
    if (executions != null)
      executions[0] = right.executions;
    return rows;
  }

  static List<Map<String, Object>> values(final String name, final int count) {
    final List<Map<String, Object>> values = new ArrayList<>(count);
    for (int i = 1; i <= count; i++)
      values.add(Map.of(name, i));
    return values;
  }
}
