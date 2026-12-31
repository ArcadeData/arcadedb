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
package com.arcadedb.engine.timeseries.promql;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.timeseries.promql.PromQLResult.InstantVector;
import com.arcadedb.engine.timeseries.promql.PromQLResult.MatrixResult;
import com.arcadedb.engine.timeseries.promql.ast.PromQLExpr;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.TimeSeriesQueryBounds;
import com.arcadedb.schema.LocalTimeSeriesType;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a PromQL evaluation may hold in memory: the number of steps of a range query, and the points of the matrix it builds, the
 * samples a range selector reads and the series a selector answers, counted against
 * {@code arcadedb.queryMaxHeapElementsAllowedPerOp} and charged to the heap budget the running queries share
 * ({@code arcadedb.queryMaxHeapRAM}).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PromQLEvaluationLimitsTest extends TestHelper {
  private static final PromQLExpr ABSENT_METRIC = new PromQLParser("limits_absent_metric").parse();
  private static final String     CAP_KEY       = GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey();

  @Test
  void aRangeOfMoreThanTheMaximumStepsIsRefused() throws Exception {
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());

    // 11,001 intervals of one second, one more than Prometheus accepts
    assertThatThrownBy(() -> evaluator.evaluateRange(ABSENT_METRIC, 0L, 11_001_000L, 1_000L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("maximum of 11000");
    // the range the previous maximum let through
    assertThatThrownBy(() -> evaluator.evaluateRange(ABSENT_METRIC, 0L, 100_000_000L, 1_000L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("maximum of 11000");
  }

  @Test
  void aRangeOfTheMaximumStepsIsAnswered() throws Exception {
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());

    // 11,000 intervals, 11,001 points: the largest range Prometheus accepts
    assertThat(evaluator.evaluateRange(ABSENT_METRIC, 0L, 11_000_000L, 1_000L)).isInstanceOf(MatrixResult.class);
  }

  @Test
  void theMatrixOfARangeQueryIsBoundedByTheElementsCap() throws Exception {
    createSeries("limits_matrix", 5, 3);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());
    final PromQLExpr expr = new PromQLParser("limits_matrix").parse();

    // 5 series at each of 41 steps are 205 points
    assertThatThrownBy(() -> evaluator.evaluateRange(expr, 0L, 40_000L, 1_000L)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(CAP_KEY);

    // 5 series at each of 10 steps fit
    final MatrixResult result = (MatrixResult) evaluator.evaluateRange(expr, 1_000L, 10_000L, 1_000L);
    assertThat(result.series()).hasSize(5);
    assertThat(result.series().getFirst().values()).hasSize(10);
  }

  @Test
  void theCapOfARangeQueryCountsTheMatrixAndTheStepTogether() throws Exception {
    createSeries("limits_together", 5, 3);
    // the matrix of the last step is 5 series and 20 points, and the scan of that step holds 5 series more
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 29L);
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());
    final PromQLExpr expr = new PromQLParser("limits_together").parse();

    assertThatThrownBy(() -> evaluator.evaluateRange(expr, 1_000L, 4_000L, 1_000L)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(CAP_KEY);
  }

  @Test
  void whatTheScansOfOneStepHoldIsGivenBackWhenTheStepEnds() throws Exception {
    createSeries("limits_steps", 1, 60);
    // every step reads a window of 30 samples: 31 elements. The matrix holds 30 points and a series, so a window that stayed held
    // from one step to the next would pass the cap at the second step
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());
    final PromQLExpr expr = new PromQLParser("count_over_time(limits_steps[30s])").parse();

    final MatrixResult result = (MatrixResult) evaluator.evaluateRange(expr, 31_000L, 60_000L, 1_000L);
    assertThat(result.series()).hasSize(1);
    assertThat(result.series().getFirst().values()).hasSize(30);
  }

  @Test
  void theWindowOfAFunctionIsGivenBackBeforeTheNextOperandIsRead() throws Exception {
    createSeries("limits_left", 1, 60);
    createSeries("limits_right", 1, 60);
    // each window is 60 samples and a series: 61 elements. Once the left function has answered, only its one sample is held, so the
    // right window fits beside it
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());

    final InstantVector sum = (InstantVector) evaluator.evaluateInstant(
        new PromQLParser("sum_over_time(limits_left[1m]) + sum_over_time(limits_right[1m])").parse(), 60_000L);
    assertThat(sum.samples()).hasSize(1);
    assertThat(sum.samples().getFirst().value()).isEqualTo(2 * 1830.0);

    // and a window alone is still refused past the cap
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 40L);
    assertThatThrownBy(() -> evaluator.evaluateInstant(
        new PromQLParser("sum_over_time(limits_left[1m]) + sum_over_time(limits_right[1m])").parse(), 60_000L))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(CAP_KEY);
  }

  @Test
  void theSamplesOfARangeSelectorAreBoundedByTheElementsCap() throws Exception {
    createSeries("limits_window", 1, 300);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());

    // the window of a range function at one instant
    assertThatThrownBy(() -> evaluator.evaluateInstant(new PromQLParser("count_over_time(limits_window[1h])").parse(), 300_000L))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(CAP_KEY);
    // the window an instant query answers as it is
    assertThatThrownBy(() -> evaluator.evaluateInstant(new PromQLParser("limits_window[1h]").parse(), 300_000L))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(CAP_KEY);
    // the window the steps of a range query read
    assertThatThrownBy(() -> evaluator.evaluateRange(new PromQLParser("rate(limits_window[1h])").parse(), 200_000L, 300_000L, 10_000L))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(CAP_KEY);

    // a window that fits the cap is answered
    final InstantVector fits = (InstantVector) evaluator.evaluateInstant(
        new PromQLParser("count_over_time(limits_window[10s])").parse(), 300_000L);
    assertThat(fits.samples()).hasSize(1);
    assertThat(fits.samples().getFirst().value()).isEqualTo(10.0);
  }

  @Test
  void theSeriesOfASelectorAreBoundedByTheElementsCap() throws Exception {
    createSeries("limits_series", 300, 1);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());

    assertThatThrownBy(() -> evaluator.evaluateInstant(new PromQLParser("limits_series").parse(), 5_000L))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(CAP_KEY);
    assertThatThrownBy(() -> evaluator.evaluateInstant(new PromQLParser("sum(limits_series)").parse(), 5_000L))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(CAP_KEY);

    final InstantVector one = (InstantVector) evaluator.evaluateInstant(
        new PromQLParser("limits_series{host=\"h1\"}").parse(), 5_000L);
    assertThat(one.samples()).hasSize(1);
  }

  @Test
  void withoutACapEverythingIsAnswered() throws Exception {
    createSeries("limits_nocap", 5, 3);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());

    final MatrixResult result = (MatrixResult) evaluator.evaluateRange(new PromQLParser("limits_nocap").parse(), 0L, 40_000L,
        1_000L);
    assertThat(result.series()).hasSize(5);
  }

  @Test
  void theMatrixOfARangeQueryIsChargedToTheHeapBudget() throws Exception {
    // 40,000 samples are past the whole budget of 1MB
    createSeries("limits_budget", 1, 40_000);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
    final long baseline = QueryHeapBudget.getReservedBytes();
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());

    assertThatThrownBy(() -> evaluator.evaluateInstant(new PromQLParser("count_over_time(limits_budget[1d])").parse(), 40_000_000L))
        .isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThat(QueryHeapBudget.getReservedBytes()).as("the refused evaluation holds nothing").isLessThanOrEqualTo(baseline);
  }

  @Test
  void whatAnEvaluationChargedIsGivenBackWhenItEnds() throws Exception {
    // 12,000 samples are past what a query buffers without reserving from the budget, and well within the budget
    createSeries("limits_released", 1, 12_000);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(512L);
    final long baseline = QueryHeapBudget.getReservedBytes();

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(getDatabaseInternal());
    final PromQLEvaluator evaluator = new PromQLEvaluator(getDatabaseInternal());
    evaluator.setCommandContext(context, TimeSeriesQueryBounds.forCommand(context));

    final InstantVector answer = (InstantVector) evaluator.evaluateInstant(
        new PromQLParser("count_over_time(limits_released[1d])").parse(), 12_000_000L);
    assertThat(answer.samples().getFirst().value()).isEqualTo(12_000.0);
    assertThat(context.getQueryHeapTracker().getUsedBytes()).isZero();
    assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);

    // and when the evaluation fails
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 5_000L);
    assertThatThrownBy(() -> evaluator.evaluateInstant(new PromQLParser("count_over_time(limits_released[1d])").parse(), 12_000_000L))
        .isInstanceOf(HeapLimitExceededException.class);
    assertThat(context.getQueryHeapTracker().getUsedBytes()).isZero();
    assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
  }

  @Test
  void thePromQLFunctionOfSQLIsBoundedByTheElementsCap() throws Exception {
    createSeries("limits_sql", 1, 300);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);

    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT promql('count_over_time(limits_sql[1h])', 300000) AS answer")) {
        rs.next();
      }
    }).hasMessageContaining(CAP_KEY);

    try (final ResultSet rs = database.query("sql", "SELECT promql('count_over_time(limits_sql[10s])', 300000) AS answer")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Object>getProperty("answer")).isNotNull();
    }
  }

  /** {@code hosts} series named h0, h1, ... of {@code samples} samples each, one second apart from the first second. */
  private void createSeries(final String typeName, final int hosts, final int samples) throws Exception {
    database.command("sql",
        "CREATE TIMESERIES TYPE " + typeName + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1");
    final LocalTimeSeriesType tsType = (LocalTimeSeriesType) database.getSchema().getType(typeName);
    final int count = hosts * samples;
    final long[] timestamps = new long[count];
    final Object[] tags = new Object[count];
    final Object[] values = new Object[count];
    int i = 0;
    for (int sample = 1; sample <= samples; sample++)
      for (int host = 0; host < hosts; host++, i++) {
        timestamps[i] = sample * 1_000L;
        tags[i] = "h" + host;
        values[i] = (double) sample;
      }
    database.begin();
    tsType.getEngine().appendSamples(timestamps, tags, values);
    database.commit();
  }

  private DatabaseInternal getDatabaseInternal() {
    return (DatabaseInternal) database;
  }
}
