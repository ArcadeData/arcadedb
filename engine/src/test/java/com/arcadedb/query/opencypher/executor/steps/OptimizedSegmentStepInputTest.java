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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.executor.operators.CartesianProduct;
import com.arcadedb.query.opencypher.executor.operators.EquiJoinKey;
import com.arcadedb.query.opencypher.executor.operators.InputRows;
import com.arcadedb.query.opencypher.executor.operators.NoRowsOperator;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.executor.operators.RowsOperator;
import com.arcadedb.query.opencypher.executor.operators.ValueHashJoin;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How much of its input a run of MATCH clauses the optimizer planned reads, and when it closes it (#15850).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class OptimizedSegmentStepInputTest {
  private static final int INPUT_ROWS = 5;

  private final BasicCommandContext context = new BasicCommandContext();
  private final CountedInput        input   = new CountedInput(context);

  @Test
  void aRunWithNoMoreRowsReadsTheInputToItsEnd() {
    for (final PhysicalOperator empty : plansWithoutRows()) {
      input.read = 0;
      input.closed = 0;
      final ResultSet rows = step(empty).syncPull(context, 100);
      assertThat(input.read).as("before a row is asked for").isZero();
      assertThat(rows.hasNext()).isFalse();
      assertThat(rows.hasNext()).isFalse();
      assertThat(input.read).as(empty.explain(0)).isEqualTo(INPUT_ROWS);
      rows.close();
      assertThat(input.closed).as(empty.explain(0)).isEqualTo(1);
    }
  }

  @Test
  void aRunClosedHalfWayReadsNoMore() {
    final ResultSet rows = step(product(2)).syncPull(context, 100);
    for (int i = 0; i < 3; i++)
      rows.next();
    rows.close();
    assertThat(rows.hasNext()).isFalse();
    assertThat(input.read).as("two rows for each row of the input").isEqualTo(2);
    assertThat(input.closed).isEqualTo(1);
  }

  @Test
  void aRunClosedBeforeItStartsReadsNothing() {
    final ResultSet rows = step(product(0)).syncPull(context, 100);
    rows.close();
    assertThat(rows.hasNext()).isFalse();
    assertThat(input.read).isZero();
  }

  @Test
  void eachPullReadsAnInputOfItsOwn() {
    final OptimizedSegmentStep step = step(product(0));
    for (int pull = 1; pull <= 2; pull++) {
      assertThat(step.syncPull(context, 100).hasNext()).isFalse();
      assertThat(input.read).isEqualTo(pull * INPUT_ROWS);
      assertThat(input.closed).isEqualTo(pull);
    }
  }

  /** The deadline has passed when the run starts, so no clock is measured: a run that did not ask for it would read every row. */
  @Test
  void theCommandDeadlineStopsTheReadToTheEnd() {
    input.rows = 1_000_000;
    context.setCommandDeadline(1, "a deadline in the past", false);
    for (final PhysicalOperator empty : plansWithoutRows()) {
      input.read = 0;
      input.closed = 0;
      final ResultSet rows = step(empty).syncPull(context, 100);
      assertThatThrownBy(rows::hasNext).isInstanceOf(TimeoutException.class).hasMessageContaining("a deadline in the past");
      assertThat(input.read).isLessThan(input.rows);
      rows.close();
      assertThat(input.closed).isEqualTo(1);
    }
  }

  private OptimizedSegmentStep step(final PhysicalOperator root) {
    final OptimizedSegmentStep step = new OptimizedSegmentStep(new PhysicalPlan(null, null, root, 1, 1), 1, context);
    step.setPrevious(input);
    return step;
  }

  /** The plans that know they have no row before they read their input to its end. */
  private static List<PhysicalOperator> plansWithoutRows() {
    return List.of(product(0), inputFirstProduct(), hashJoin(true), hashJoin(false), new NoRowsOperator("WHERE false", List.of()));
  }

  private static InputRows inputRows() {
    return new InputRows(1, new String[0], new TargetLabels[0], 100);
  }

  /** The input rows crossed with a side of {@code rows} rows, which is asked for its first one before the input. */
  private static PhysicalOperator product(final int rows) {
    final Result row = new ResultInternal().setProperty("m", 1);
    return new CartesianProduct(inputRows(), new RowsOperator(Collections.nCopies(rows, row)), 1, 1);
  }

  /** The input rows crossed with a side that is empty and costs more: the product asks the input for a row first, then closes it. */
  private static PhysicalOperator inputFirstProduct() {
    return new CartesianProduct(inputRows(), new RowsOperator(List.of()) {
      @Override
      public double getEstimatedCost() {
        return 1000;
      }
    }, 1, 1);
  }

  /** The input rows joined by value with an empty side: they are the ones read into the table, or the ones that probe it. */
  private static PhysicalOperator hashJoin(final boolean buildInput) {
    return new ValueHashJoin(inputRows(), new RowsOperator(List.of()),
        new EquiJoinKey[] { EquiJoinKey.of(new VariableExpression("k"), new VariableExpression("m")) }, 1, 1, null, buildInput);
  }

  private static final class CountedInput extends AbstractExecutionStep {
    private int rows = INPUT_ROWS;
    private int read;
    private int closed;

    private CountedInput(final CommandContext context) {
      super(context);
    }

    @Override
    public ResultSet syncPull(final CommandContext ctx, final int nRecords) {
      return new ResultSet() {
        private int next = 0;

        @Override
        public boolean hasNext() {
          return next < rows;
        }

        @Override
        public Result next() {
          ++read;
          return new ResultInternal().setProperty("k", next++);
        }

        @Override
        public void close() {
          ++closed;
        }
      };
    }
  }
}
