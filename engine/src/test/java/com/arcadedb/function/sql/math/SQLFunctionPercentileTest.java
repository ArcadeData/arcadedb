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
package com.arcadedb.function.sql.math;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;

class SQLFunctionPercentileTest {

  private SQLFunctionPercentile percentile;

  @BeforeEach
  void beforeMethod() {
    percentile = new SQLFunctionPercentile();
  }

  @Test
  void empty() {
    final Object result = percentile.getResult();
    assertThat(result).isNull();
  }

  @Test
  void singleValueLower() {
    percentile.execute(null, null, null, new Object[] { 10, .25 }, null);
    assertThat(percentile.getResult()).isEqualTo(10);
  }

  @Test
  void singleValueUpper() {
    percentile.execute(null, null, null, new Object[] { 10, .75 }, null);
    assertThat(percentile.getResult()).isEqualTo(10);
  }

  @Test
  void test50thPercentileOdd() {
    final int[] scores = { 1, 2, 3, 4, 5 };

    for (final int s : scores) {
      percentile.execute(null, null, null, new Object[] { s, .5 }, null);
    }

    final Object result = percentile.getResult();
    assertThat(result).isEqualTo(3.0);
  }

  @Test
  void test50thPercentileOddWithNulls() {
    final Integer[] scores = { null, 1, 2, null, 3, 4, null, 5 };

    for (final Integer s : scores) {
      percentile.execute(null, null, null, new Object[] { s, .5 }, null);
    }

    final Object result = percentile.getResult();
    assertThat(result).isEqualTo(3.0);
  }

  @Test
  void test50thPercentileEven() {
    final int[] scores = { 1, 2, 4, 5 };

    for (final int s : scores) {
      percentile.execute(null, null, null, new Object[] { s, .5 }, null);
    }

    final Object result = percentile.getResult();
    assertThat(result).isEqualTo(3.0);
  }

  @Test
  void firstQuartile() {
    final int[] scores = { 1, 2, 3, 4, 5 };

    for (final int s : scores) {
      percentile.execute(null, null, null, new Object[] { s, .25 }, null);
    }

    final Object result = percentile.getResult();
    assertThat(result).isEqualTo(1.5);
  }

  @Test
  void thirdQuartile() {
    final int[] scores = { 1, 2, 3, 4, 5 };

    for (final int s : scores) {
      percentile.execute(null, null, null, new Object[] { s, .75 }, null);
    }

    final Object result = percentile.getResult();
    assertThat(result).isEqualTo(4.5);
  }

  @Test
  void multiQuartile() {
    final int[] scores = { 1, 2, 3, 4, 5 };

    for (final int s : scores) {
      percentile.execute(null, null, null, new Object[] { s, .25, .75 }, null);
    }

    final List<Number> result = (List<Number>) percentile.getResult();
    assertThat(result.getFirst().doubleValue()).isEqualTo(1.5);
    assertThat(result.get(1).doubleValue()).isEqualTo(4.5);
  }

  /** Issue #14931: a quantile between an infinity and a finite value is the infinity, not -inf + inf = NaN. */
  @Test
  void interpolationNextToAnInfinityAnswersTheInfinity() {
    assertThat(quantile(0.5, Double.NEGATIVE_INFINITY, -2.0)).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(quantile(0.5, 1.0, Double.POSITIVE_INFINITY)).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(quantile(0.25, Double.NEGATIVE_INFINITY, -2.0, 1.5, 3.0)).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(quantile(0.2, Double.NEGATIVE_INFINITY, -2.0, 1.5, 3.0)).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(quantile(0.5, Double.NEGATIVE_INFINITY, -2.0, 1.5, 3.0)).isEqualTo(-0.25);
    assertThat(quantile(0.5, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY)).isEqualTo(Double.POSITIVE_INFINITY);
    // NO VALUE LIES BETWEEN THE TWO INFINITIES
    assertThat(quantile(0.5, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY)).isEqualTo(Double.NaN);

    final SQLFunctionMedian median = new SQLFunctionMedian();
    median.execute(null, null, null, new Object[] { Double.NEGATIVE_INFINITY }, null);
    median.execute(null, null, null, new Object[] { -2.0 }, null);
    assertThat(median.getResult()).isEqualTo(Double.NEGATIVE_INFINITY);
  }

  /** Issue #14931: two finite neighbours whose distance overflows the double are interpolated without going through +inf. */
  @Test
  void interpolationBetweenFiniteValuesWhoseDistanceOverflowsStaysFinite() {
    // MAX - (-MAX) OVERFLOWS TO +INF, WHICH ANSWERED +INF (OR -INF + INF = NaN DOWN THE LINE) FOR A POINT BETWEEN TWO FINITE VALUES
    assertThat(quantile(0.5, -Double.MAX_VALUE, Double.MAX_VALUE)).isEqualTo(0.0);
    assertThat(quantile(0.5, -Double.MAX_VALUE, -Double.MAX_VALUE, Double.MAX_VALUE, Double.MAX_VALUE)).isEqualTo(0.0);
    assertThat((Double) quantile(0.4, -Double.MAX_VALUE, Double.MAX_VALUE)).isCloseTo(-0.6 * Double.MAX_VALUE, withinPercentage(0.0001));

    final SQLFunctionMedian median = new SQLFunctionMedian();
    median.execute(null, null, null, new Object[] { -Double.MAX_VALUE }, null);
    median.execute(null, null, null, new Object[] { Double.MAX_VALUE }, null);
    assertThat(median.getResult()).isEqualTo(0.0);
  }

  private static Object quantile(final double q, final double... values) {
    final SQLFunctionPercentile p = new SQLFunctionPercentile();
    for (final double v : values)
      p.execute(null, null, null, new Object[] { v, q }, null);
    return p.getResult();
  }
}
