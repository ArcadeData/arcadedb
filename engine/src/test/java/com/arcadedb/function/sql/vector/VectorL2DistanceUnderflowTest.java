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
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;

/**
 * Issue #14512: the squares of the differences are summed in float by JVector: a difference below about 1e-19 squares into the
 * subnormal range and one below about 4e-23 squares to zero, so the distance of two different float vectors read 0.0 (or lost most
 * of its digits) although it is an ordinary float.
 */
class VectorL2DistanceUnderflowTest extends TestHelper {

  @Test
  void aSmallDistanceKeepsItsValue() {
    for (final float scale : new float[] { 1e-15f, 1e-20f, 1e-25f, 1e-30f, 1e-35f }) {
      final float[] a = { 3 * scale, 0, 0, 0 };
      final float[] b = { 0, 4 * scale, 0, 0 };
      // the distance is 5 * scale
      final double expected = 5.0 * scale;
      assertThat((double) VectorUtils.l2Distance(a, b)).as("scale " + scale).isCloseTo(expected, withinPercentage(0.001));
      assertThat((double) sql(a, b)).as("SQL at scale " + scale).isCloseTo(expected, withinPercentage(0.001));
    }
  }

  @Test
  void aLongVectorOfSmallDifferencesKeepsItsValue() {
    final float[] a = new float[768];
    final float[] b = new float[768];
    for (int i = 0; i < a.length; i++)
      b[i] = 1e-24f * (1 + i % 7);
    assertThat((double) VectorUtils.l2Distance(a, b)).isCloseTo(Math.sqrt(VectorUtils.squaredL2DistanceDouble(a, b)),
        withinPercentage(0.001));
  }

  /**
   * Every square is subnormal (about 100 times Float.MIN_VALUE, so each one is rounded by up to half a percent) while their sum
   * over 100k dimensions is a normal float: a floor fixed at Float.MIN_NORMAL accepts that sum and answers about 0.18% short.
   */
  @Test
  void manySubnormalSquaresWhoseSumIsNormalKeepTheirValue() {
    final float[] a = new float[100_000];
    final float[] b = new float[100_000];
    for (int i = 0; i < b.length; i++)
      b[i] = 3.75e-22f;
    final double expected = Math.sqrt(VectorUtils.squaredL2DistanceDouble(a, b));
    assertThat(expected * expected).isGreaterThan(Float.MIN_NORMAL);
    assertThat((double) VectorUtils.l2Distance(a, b)).isCloseTo(expected, withinPercentage(0.001));
    assertThat((double) sql(a, b)).isCloseTo(expected, withinPercentage(0.001));
  }

  @Test
  void identicalVectorsAreAtDistanceZero() {
    final float[] a = { 1e-30f, 2e-30f, 3e-30f };
    assertThat(VectorUtils.l2Distance(a, a.clone())).isZero();
    assertThat(VectorUtils.l2Distance(new float[4], new float[4])).isZero();
  }

  @Test
  void anOrdinaryDistanceIsUnchanged() {
    final float[] a = { 1, 2, 3, 4 };
    final float[] b = { 4, 6, 3, 4 };
    assertThat(VectorUtils.l2Distance(a, b)).isEqualTo(5.0f);
    assertThat(sql(a, b)).isEqualTo(5.0f);
  }

  private float sql(final float[] a, final float[] b) {
    try (final ResultSet rs = database.query("sql", "SELECT vector.l2Distance(:a, :b) AS d", Map.of("a", a, "b", b))) {
      return rs.next().<Number>getProperty("d").floatValue();
    }
  }
}
