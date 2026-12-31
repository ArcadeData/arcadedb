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

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.promql.PromQLResult.InstantVector;
import com.arcadedb.engine.timeseries.promql.PromQLResult.MatrixResult;
import com.arcadedb.engine.timeseries.promql.PromQLResult.MatrixSeries;
import com.arcadedb.engine.timeseries.promql.PromQLResult.RangeSeries;
import com.arcadedb.engine.timeseries.promql.PromQLResult.VectorSample;
import com.arcadedb.schema.LocalTimeSeriesType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Regression tests that pin PromQL answers to what Prometheus v3.5.0 answers for the same samples: {@code rate()},
 * {@code irate()} and {@code increase()} of a series with one sample in the window and the order of the extrapolation limits,
 * the timestamp of every element of an instant vector, and the staleness marker that ends a series.
 */
class PromQLPrometheusParityTest extends TestHelper {
  /*
   * Regression test for issue #11980: {@code rate()}, {@code irate()} and {@code increase()} answered {@code 0} for a series with
   * one sample in the window, where Prometheus answers no sample for it. The zeros then moved every aggregation above them. The
   * expected values are what Prometheus v3.5.0 answers for the same samples.
   */
  private static final long T = 1_700_000_000_000L;

  // Regression: #11980
  @Test
  void aSeriesWithOneSampleInTheWindowAnswersNothing() {
    database.command("sql", "CREATE TIMESERIES TYPE cnt TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO cnt SET ts = " + T + ", host = 'a', value = 10.0");
      database.command("sql", "INSERT INTO cnt SET ts = " + (T + 30_000) + ", host = 'a', value = 40.0");
      database.command("sql", "INSERT INTO cnt SET ts = " + (T + 10_000) + ", host = 'b', value = 5.0");
    });

    final long at = T + 40_000;
    assertThat(byHost("rate(cnt[1m])", at)).containsOnlyKeys("a");
    assertThat(byHost("rate(cnt[1m])", at).get("a")).isCloseTo(50.0 / 60.0, within(1e-9));
    assertThat(byHost("irate(cnt[1m])", at)).containsExactly(Map.entry("a", 1.0));
    assertThat(byHost("increase(cnt[1m])", at)).containsExactly(Map.entry("a", 50.0));

    assertThat(single("avg(rate(cnt[1m]))", at)).isCloseTo(50.0 / 60.0, within(1e-9));
    assertThat(single("min(increase(cnt[1m]))", at)).isEqualTo(50.0);
    assertThat(single("count(rate(cnt[1m]))", at)).isEqualTo(1.0);

    // the other range functions still answer a single-sample series
    assertThat(byHost("count_over_time(cnt[1m])", at)).containsOnlyKeys("a", "b");
  }

  // Regression: #11980
  @Test
  void irateAnswersNothingWhenItsLastTwoSamplesShareATimestamp() {
    database.command("sql", "CREATE TIMESERIES TYPE dup TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO dup SET ts = " + T + ", host = 'a', value = 1.0");
      database.command("sql", "INSERT INTO dup SET ts = " + (T + 10_000) + ", host = 'a', value = 2.0");
      database.command("sql", "INSERT INTO dup SET ts = " + (T + 10_000) + ", host = 'a', value = 3.0");
      database.command("sql", "INSERT INTO dup SET ts = " + (T + 5_000) + ", host = 'b', value = 1.0");
      database.command("sql", "INSERT INTO dup SET ts = " + (T + 5_000) + ", host = 'b', value = 1.0");
    });

    final long at = T + 20_000;
    assertThat(byHost("irate(dup[1m])", at)).isEmpty();
    // rate() still has two distinct times for host a, none for host b
    assertThat(byHost("rate(dup[1m])", at)).containsOnlyKeys("a");
  }

  // Regression: #11980
  @Test
  void aRangeQueryHasNoPointAtAStepWhereTheSeriesHasOneSample() {
    database.command("sql", "CREATE TIMESERIES TYPE rng TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO rng SET ts = " + T + ", host = 'a', value = 10.0");
      database.command("sql", "INSERT INTO rng SET ts = " + (T + 30_000) + ", host = 'a', value = 40.0");
      database.command("sql", "INSERT INTO rng SET ts = " + (T + 10_000) + ", host = 'b', value = 5.0");
    });

    // steps at T+10s, +20s, +30s, +40s: host a has its second sample from T+30s on, host b never has one
    final MatrixResult matrix = (MatrixResult) new PromQLEvaluator((DatabaseInternal) database).evaluateRange(
        new PromQLParser("increase(rng[1m])").parse(), T + 10_000, T + 40_000, 10_000);

    assertThat(matrix.series()).hasSize(1);
    final MatrixSeries a = matrix.series().getFirst();
    assertThat(a.labels()).containsEntry("host", "a");
    assertThat(a.values()).hasSize(2);
    assertThat(a.values().get(0)[0]).isEqualTo((double) (T + 30_000));
    assertThat(a.values().get(1)[0]).isEqualTo((double) (T + 40_000));
    for (final double[] point : a.values())
      assertThat(point[1]).isGreaterThan(0.0);
  }

  // Regression: #11980
  /**
   * The evaluator asks {@link PromQLFunctions#answers} before it calls the function. A caller that does not must not get the
   * {@code 0} placeholder back: the functions apply the same rule and answer the absent marker.
   */
  @Test
  void theFunctionsThemselvesNeverAnswerAZeroNobodyMeasured() {
    final RangeSeries one = new RangeSeries(Map.of("host", "b"), List.of(new double[] { T, 5.0 }), T - 60_000, T);
    final RangeSeries sameTime = new RangeSeries(Map.of("host", "b"),
        List.of(new double[] { T - 10_000, 1.0 }, new double[] { T, 2.0 }, new double[] { T, 3.0 }), T - 60_000, T);

    for (final String function : List.of("rate", "increase", "irate"))
      assertThat(PromQLFunctions.answers(function, one)).as(function).isFalse();
    assertThat(PromQLFunctions.rate(one)).isNaN();
    assertThat(PromQLFunctions.increase(one)).isNaN();
    assertThat(PromQLFunctions.irate(one)).isNaN();

    // the last two samples share a timestamp: irate() has nothing to divide by, rate() still has two distinct times
    assertThat(PromQLFunctions.answers("irate", sameTime)).isFalse();
    assertThat(PromQLFunctions.irate(sameTime)).isNaN();
    assertThat(PromQLFunctions.answers("rate", sameTime)).isTrue();
    assertThat(PromQLFunctions.rate(sameTime)).isGreaterThan(0.0);
  }

  private Map<String, Double> byHost(final String query, final long atMs) {
    return evaluate(query, atMs).samples().stream()
        .collect(Collectors.toMap(s -> s.labels().get("host"), VectorSample::value));
  }

  private double single(final String query, final long atMs) {
    final InstantVector vector = evaluate(query, atMs);
    assertThat(vector.samples()).hasSize(1);
    return vector.samples().getFirst().value();
  }

  private InstantVector evaluate(final String query, final long atMs) {
    return (InstantVector) new PromQLEvaluator((DatabaseInternal) database).evaluateInstant(new PromQLParser(query).parse(), atMs);
  }

  /*
   * Regression test for issue #11981: {@code rate()}/{@code increase()} applied the counter zero-point limit BEFORE the
   * extrapolation threshold, the order Prometheus changed in 2.51 (prometheus/prometheus#13725). A zero point that falls between half
   * a sample spacing and the window start then extrapolated past the half spacing. The expected values are what Prometheus v3.5.0
   * answers for the same samples.
   */
  // Regression: #11981
  @Test
  void theZeroPointNoLongerExtrapolatesPastHalfASampleSpacing() {
    database.command("sql", "CREATE TIMESERIES TYPE cnt TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO cnt SET ts = 1700000200000, host = 'c', value = 4.11");
      database.command("sql", "INSERT INTO cnt SET ts = 1700000201492, host = 'c', value = 8.106");
    });

    // sampled interval 1.492 s, increase 3.996, zero point 1.535 s before the first sample, window start 200 s before it:
    // (1.492 + 0.746 + 0.746) / 1.492 * 3.996 = 7.992, where the old order answered (1.492 + 1.535 + 0.746) / 1.492 * 3.996 = 10.104
    assertThat(value("increase(cnt[10m])", 1_700_000_600_000L)).isCloseTo(7.992, within(1e-9));
    assertThat(value("rate(cnt[10m])", 1_700_000_600_000L)).isCloseTo(7.992 / 600, within(1e-12));
  }

  // Regression: #11981
  @Test
  void aZeroPointInsideHalfASpacingStillLimitsTheExtrapolation() {
    // first value 1, increase 100 over 10 s: the zero point is 0.1 s back, under the 5 s half spacing, so it wins in both orders
    database.command("sql", "CREATE TIMESERIES TYPE cnt2 TIMESTAMP ts FIELDS (value DOUBLE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO cnt2 SET ts = 1700000100000, value = 1.0");
      database.command("sql", "INSERT INTO cnt2 SET ts = 1700000110000, value = 101.0");
    });

    // window (1700000060, 1700000120]: start 40 s before the first sample (past the 11 s threshold), end 10 s after the last (under it)
    // (10 + 0.1 + 10) / 10 * 100 = 201
    assertThat(value("increase(cnt2[1m])", 1_700_000_120_000L)).isCloseTo(201.0, within(1e-9));
  }

  // Regression: #11981
  @Test
  void theCounterResetCorrectedTotalGoesThroughTheNewOrder() {
    // 5 -> 15 -> 4: the last step is a counter reset, so the corrected total is 10 + 4 = 14 (a last-minus-first total would be -1 and
    // would skip the zero point altogether). Sampled interval 20 s, average spacing 10 s, threshold 11 s, zero point
    // 20 * 5 / 14 = 7.142857 s back: between the 5 s half spacing and the threshold, the band where the two orders differ.
    database.command("sql", "CREATE TIMESERIES TYPE cnt3 TIMESTAMP ts FIELDS (value DOUBLE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO cnt3 SET ts = 1700000200000, value = 5.0");
      database.command("sql", "INSERT INTO cnt3 SET ts = 1700000210000, value = 15.0");
      database.command("sql", "INSERT INTO cnt3 SET ts = 1700000220000, value = 4.0");
    });

    // window (1700000000, 1700000600]: start 200 s and end 380 s away, both past the threshold, so each extrapolates half a spacing:
    // (20 + 5 + 5) / 20 * 14 = 21, where the old order answered (20 + 7.142857 + 5) / 20 * 14 = 22.5
    assertThat(value("increase(cnt3[10m])", 1_700_000_600_000L)).isCloseTo(21.0, within(1e-9));
    assertThat(value("rate(cnt3[10m])", 1_700_000_600_000L)).isCloseTo(21.0 / 600, within(1e-12));
  }

  private double value(final String query, final long atMs) {
    final InstantVector vector = (InstantVector) new PromQLEvaluator((DatabaseInternal) database)
        .evaluateInstant(new PromQLParser(query).parse(), atMs);
    assertThat(vector.samples()).hasSize(1);
    return vector.samples().getFirst().value();
  }

  /*
   * Regression test for issue #11990: an instant query answered a selector, and every aggregation and operator over it, at the
   * timestamp of the STORED sample each element came from ({@code count(up)} at T+46s stamped T+30s). Prometheus stamps every element
   * of an instant vector with the evaluation time.
   */
  private static final long   T_EVAL     = 1_700_005_000_000L;

  /** Prometheus' value.StaleNaN, spelled out rather than read from the evaluator so the test pins the wire value. */
  private static final double STALE = Double.longBitsToDouble(0x7ff0000000000002L);

  // Regression: #11990
  @Test
  void everyElementOfAnInstantVectorIsAtTheEvaluationTime() {
    database.command("sql", "CREATE TIMESERIES TYPE g TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 2");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO g SET ts = " + T_EVAL + ", host = 'a', value = 1.0");
      database.command("sql", "INSERT INTO g SET ts = " + (T_EVAL - 10_000) + ", host = 'b', value = 2.0");
    });

    final long at = T_EVAL + 30_500;
    for (final String query : new String[] { "g", "sum(g)", "count(g)", "g * 2", "g > 0", "-g", "abs(g)", "topk(1, g)",
        "g offset 1s", "max by (host) (g)", "g + g", "g > bool 1" }) {
      final InstantVector vector = evaluate(query, at);
      assertThat(vector.samples()).as(query).isNotEmpty();
      for (final VectorSample sample : vector.samples())
        assertThat(sample.timestampMs()).as(query).isEqualTo(at);
    }
  }

  // Regression: #11990
  /**
   * The stale-marker drop (issue #11991) and the evaluation-time stamp share one pass over the selector's answer: a series that
   * ended must stay out of the vector, and the live series next to it must still be stamped with the evaluation time, with and
   * without the compaction of the stored samples.
   */
  @Test
  void aSeriesEndedByAStalenessMarkerStaysOutAndTheLiveOnesAreAtTheEvaluationTime() throws IOException {
    database.command("sql", "CREATE TIMESERIES TYPE up TIMESTAMP ts TAGS (job STRING) FIELDS (value DOUBLE) SHARDS 2");
    final TimeSeriesEngine engine = ((LocalTimeSeriesType) database.getSchema().getType("up")).getEngine();
    database.begin();
    engine.appendSamples(new long[] { T_EVAL, T_EVAL + 15_000, T_EVAL, T_EVAL + 15_000 }, new Object[] { "a", "a", "b", "b" },
        new Object[] { 1.0, STALE, 1.0, 1.0 });
    database.commit();

    assertEndedSeriesIsOutAndTheLiveOneIsAtEvaluationTime();
    engine.compactAll();
    assertEndedSeriesIsOutAndTheLiveOneIsAtEvaluationTime();
  }

  private void assertEndedSeriesIsOutAndTheLiveOneIsAtEvaluationTime() {
    final long at = T_EVAL + 20_500;

    final InstantVector selector = evaluate("up", at);
    assertThat(selector.samples()).hasSize(1);
    assertThat(selector.samples().getFirst().labels()).containsEntry("job", "b");
    assertThat(selector.samples().getFirst().timestampMs()).isEqualTo(at);

    for (final String query : new String[] { "sum(up)", "count(up)", "up * 2", "-up", "abs(up)", "topk(2, up)",
        "max by (job) (up)" }) {
      final InstantVector vector = evaluate(query, at);
      assertThat(vector.samples()).as(query).hasSize(1);
      assertThat(vector.samples().getFirst().timestampMs()).as(query).isEqualTo(at);
    }
    // the ended series is no element of the aggregation either: a NaN from the marker would turn the sum into NaN
    assertThat(evaluate("sum(up)", at).samples().getFirst().value()).isEqualTo(1.0);
    assertThat(evaluate("count(up)", at).samples().getFirst().value()).isEqualTo(1.0);
  }

  /*
   * Regression test for issue #11991: a Prometheus remote write ends a series with a staleness marker, the NaN with bits
   * {@code 0x7ff0000000000002}. It was read as an ordinary NaN measurement, so the ended series stayed in {@code up} as NaN for the
   * whole lookback, {@code sum(up)} became NaN and {@code count_over_time} counted the marker. The expected values are what
   * Prometheus v3.5.0 answers for the same samples, on the mutable layer and after compaction.
   */
  // Regression: #11991
  @Test
  void aSeriesEndedByAStalenessMarkerLeavesTheVectorAndTheMarkerIsNoSample() throws Exception {
    database.command("sql", "CREATE TIMESERIES TYPE up TIMESTAMP ts TAGS (job STRING) FIELDS (value DOUBLE) SHARDS 1");
    final TimeSeriesEngine engine = ((LocalTimeSeriesType) database.getSchema().getType("up")).getEngine();
    database.begin();
    engine.appendSamples(new long[] { T, T + 15_000, T + 30_000, T, T + 15_000, T + 30_000, T + 45_000 },
        new Object[] { "a", "a", "a", "b", "b", "b", "b" },
        new Object[] { 1.0, 1.0, STALE, 1.0, 1.0, 1.0, 1.0 });
    // an ORDINARY NaN is a value, and Prometheus answers it as NaN
    engine.appendSamples(new long[] { T + 30_000 }, new Object[] { "c" }, new Object[] { Double.NaN });
    database.commit();

    assertPrometheusAnswers();
    engine.compactAll();
    assertPrometheusAnswers();
  }

  private void assertPrometheusAnswers() {
    // before the marker the series is there
    assertThat(byJob("up", T + 20_000)).containsOnlyKeys("a", "b");

    // from the marker on it is gone; the ordinary NaN of job c stays
    final Map<String, Double> at31 = byJob("up", T + 31_000);
    assertThat(at31).containsOnlyKeys("b", "c");
    assertThat(at31.get("c")).isNaN();
    assertThat(byJob("up{job=~\"a|b\"}", T + 46_000)).containsOnlyKeys("b");
    assertThat(single("count(up{job=~\"a|b\"})", T + 31_000)).isEqualTo(1.0);
    assertThat(single("sum(up{job=~\"a|b\"})", T + 31_000)).isEqualTo(1.0);

    // the marker is not a sample of any range
    assertThat(byJob("count_over_time(up[1m])", T + 31_000)).containsEntry("a", 2.0).containsEntry("b", 3.0);
    assertThat(byJob("max_over_time(up[1m])", T + 31_000)).containsEntry("a", 1.0);
    // a range holding nothing but the marker has no series for it: [5s] at T+31s is (T+26s, T+31s], and the only row of job a
    // in it is the marker at T+30s (its last real sample is at T+15s), while job b has a real sample there
    assertThat(byJob("count_over_time(up[5s])", T + 31_000)).containsEntry("b", 1.0);
    assertThat(byJob("count_over_time(up[5s])", T + 31_000)).doesNotContainKey("a");
  }

  private Map<String, Double> byJob(final String query, final long atMs) {
    return evaluate(query, atMs).samples().stream().collect(Collectors.toMap(s -> s.labels().get("job"), VectorSample::value));
  }

  // Regression: #16263
  /**
   * {@code Inf} and {@code NaN} were read as metric names, so {@code a / b < Inf} answered nothing. The expected values are what
   * Prometheus v3.5.0 answers for the same samples.
   */
  @Test
  void comparingWithInfDropsTheSeriesDividedByZero() {
    for (final String type : List.of("num", "den"))
      database.command("sql", "CREATE TIMESERIES TYPE " + type + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO num SET ts = " + T + ", host = 'a', value = 10.0");
      database.command("sql", "INSERT INTO den SET ts = " + T + ", host = 'a', value = 2.0");
      database.command("sql", "INSERT INTO num SET ts = " + T + ", host = 'b', value = 1.0");
      database.command("sql", "INSERT INTO den SET ts = " + T + ", host = 'b', value = 0.0");
    });

    for (final String query : new String[] { "num / den < Inf", "num / den < +Inf", "num / den != inf" })
      assertThat(byHost(query, T)).as(query).containsExactly(Map.entry("a", 5.0));
    assertThat(byHost("-num / den > -Inf", T)).containsExactly(Map.entry("a", -5.0));
    assertThat(byHost("num / den == Inf", T)).containsExactly(Map.entry("b", Double.POSITIVE_INFINITY));
    assertThat(byHost("num / den != NaN", T)).containsOnlyKeys("a", "b");
  }
}
