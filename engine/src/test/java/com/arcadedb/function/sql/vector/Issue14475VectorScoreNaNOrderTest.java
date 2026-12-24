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
package com.arcadedb.function.sql.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14475: {@code vector.multiScore} MAX/MIN and {@code vector.normalizeScores} seeded their running extremes with the first
 * score, so a NaN in the first slot poisoned the answer while a NaN anywhere else was skipped. The answer must not depend on the
 * order of the scores.
 */
class Issue14475VectorScoreNaNOrderTest extends TestHelper {

  @Test
  void multiScoreMaxAndMinPropagateANaNWhereverItIs() {
    for (final String method : new String[] { "MAX", "MIN" }) {
      assertThat(multiScore(Arrays.asList(Double.NaN, 1.0, 2.0), method)).as(method + ", NaN first").isNaN();
      assertThat(multiScore(Arrays.asList(1.0, Double.NaN, 2.0), method)).as(method + ", NaN in the middle").isNaN();
      assertThat(multiScore(Arrays.asList(1.0, 2.0, Double.NaN), method)).as(method + ", NaN last").isNaN();
    }
  }

  @Test
  void multiScoreMaxAndMinOfOrdinaryScoresAreUnchanged() {
    assertThat(multiScore(List.of(1.0, 3.0, 2.0), "MAX")).isEqualTo(3f);
    assertThat(multiScore(List.of(3.0, 1.0, 2.0), "MIN")).isEqualTo(1f);
    assertThat(multiScore(List.of(-1.0, Double.NEGATIVE_INFINITY), "MAX")).isEqualTo(-1f);
    assertThat(multiScore(List.of(-1.0, Double.POSITIVE_INFINITY), "MIN")).isEqualTo(-1f);
  }

  @Test
  void normalizeScoresSkipsANaNWhereverItIsAndKeepsItInItsSlot() {
    assertThat(normalize(Arrays.asList(Double.NaN, 1.0, 2.0))).containsExactly(Float.NaN, 0f, 1f);
    assertThat(normalize(Arrays.asList(1.0, Double.NaN, 2.0))).containsExactly(0f, Float.NaN, 1f);
    assertThat(normalize(Arrays.asList(1.0, 2.0, Double.NaN))).containsExactly(0f, 1f, Float.NaN);
  }

  @Test
  void normalizeScoresWithOneDistinctScoreBesidesANaNFillsTheMidpoint() {
    assertThat(normalize(Arrays.asList(Double.NaN, 4.0, 4.0))).containsExactly(Float.NaN, 0.5f, 0.5f);
    assertThat(normalize(Arrays.asList(4.0, 4.0, Double.NaN))).containsExactly(0.5f, 0.5f, Float.NaN);
    assertThat(normalize(Arrays.asList(Double.NaN, Double.NaN))).containsExactly(Float.NaN, Float.NaN);
  }

  @Test
  void normalizeScoresOfOrdinaryScoresIsUnchanged() {
    assertThat(normalize(List.of(2.0, 4.0, 3.0))).containsExactly(0f, 1f, 0.5f);
    assertThat(normalize(List.of(7.0, 7.0))).containsExactly(0.5f, 0.5f);
  }

  private float multiScore(final List<Double> scores, final String method) {
    try (final ResultSet rs = database.query("sql", "SELECT vector.multiScore(?, '" + method + "') AS r", scores)) {
      return ((Number) rs.next().getProperty("r")).floatValue();
    }
  }

  private float[] normalize(final List<Double> scores) {
    try (final ResultSet rs = database.query("sql", "SELECT vector.normalizeScores(?) AS r", scores)) {
      return rs.next().getProperty("r");
    }
  }
}
