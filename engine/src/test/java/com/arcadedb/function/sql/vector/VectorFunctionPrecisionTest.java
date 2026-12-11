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
import com.arcadedb.database.RID;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.assertj.core.api.Assertions.withinPercentage;

/**
 * Regression tests for the numeric range and precision of the vector functions: the aggregates accumulate in double, a
 * normalization keeps the direction of a vector whose magnitude is outside the float range, and the scalar reductions
 * (dot product, distances, norms, multi-score) widen before they multiply or sum, in the engine and through SQL.
 */
class VectorFunctionPrecisionTest extends TestHelper {
  /*
   * Issue #12852: {@code vector.avg} and {@code vector.sum} kept their running sum in a float. Past a few thousand rows the sum
   * stopped growing next to the addends (a million rows of 0.1 averaged 0.10095834), and an average whose sum did not fit a float
   * answered Infinity although the average did.
   */
  // Regression: #12852
  @Test
  void anAverageWhoseSumOverflowsAFloatIsTheTrueAverage() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("T").createProperty("v", Type.ARRAY_OF_FLOATS);
      database.newDocument("T").set("v", new float[] { 3.0e38f, 1f }).save();
      database.newDocument("T").set("v", new float[] { 3.0e38f, 3f }).save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT vector.avg(v) AS avg, vector.sum(v) AS sum FROM T")) {
      final var row = rs.next();
      assertThat(row.<float[]>getProperty("avg")).containsExactly(3.0e38f, 2f);
      // the control: the true sum 6e38 is beyond a float, so Infinity is the answer there
      assertThat(row.<float[]>getProperty("sum")).containsExactly(Float.POSITIVE_INFINITY, 4f);
    }
  }

  // Regression: #12852
  @Test
  void aMillionRowsDoNotDrift() {
    final SQLFunctionVectorAvg avg = new SQLFunctionVectorAvg();
    final SQLFunctionVectorSum sum = new SQLFunctionVectorSum();
    final Object[] row = { new float[] { 0.1f, 1f } };
    for (int i = 0; i < 1_000_000; i++) {
      avg.execute(null, null, null, row, null);
      sum.execute(null, null, null, row, null);
    }

    final float[] average = (float[]) avg.getResult();
    assertThat(average[0]).isCloseTo(0.1f, within(1.0e-7f));
    assertThat(average[1]).isEqualTo(1f);
    final float[] total = (float[]) sum.getResult();
    // 1,000,000 x 0.1f = 100000.0015...: the float running sum answered 100958.34
    assertThat(total[0]).isCloseTo(100000f, within(0.5f));
    assertThat(total[1]).isEqualTo(1_000_000f);
  }

  // Regression: #12852
  @Test
  void aSumPastTheFloatIntegerRangeKeepsGrowing() {
    // a float stops counting at 2^24: adding 1 to 16,777,216 leaves it unchanged
    final SQLFunctionVectorAvg avg = new SQLFunctionVectorAvg();
    final Object[] row = { new float[] { 1f } };
    for (int i = 0; i < 17_000_000; i++)
      avg.execute(null, null, null, row, null);
    assertThat(((float[]) avg.getResult())[0]).isEqualTo(1f);
  }

  // Regression: #12852
  @Test
  void aRecommendationCentroidWhoseSumOverflowsAFloatIsTheTrueMean() {
    // vector.recommend averages its example embeddings the same way, and overflowed the same way
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      database.getSchema().createDocumentType("E").createProperty("embedding", Type.ARRAY_OF_FLOATS);
      rids.add(database.newDocument("E").set("embedding", new float[] { 3.0e38f, 1f }).save().getIdentity());
      rids.add(database.newDocument("E").set("embedding", new float[] { 3.0e38f, 3f }).save().getIdentity());
    });

    final float[] centroid = new SQLFunctionVectorRecommend().centroidFromRids(database, rids, "embedding", "positives");
    assertThat(centroid).containsExactly(3.0e38f, 2f);
  }

  /*
   * Issue #12853: {@code vector.normalize} narrowed the magnitude to a float before dividing by it. A vector whose magnitude does not
   * fit a float came back all zeros, and one whose reciprocal does not fit came back Infinity and NaN, though the direction of both
   * is well defined.
   */
  // Regression: #12853
  @Test
  void aMagnitudeBeyondTheFloatRangeKeepsTheDirection() {
    // magnitude 4.2e38
    assertThat(normalize(3.0e38f, 3.0e38f)).containsExactly(0.70710677f, 0.70710677f);
    assertThat(normalize(3.0e38f, -3.0e38f)).containsExactly(0.70710677f, -0.70710677f);
    assertThat(normalize(Float.MAX_VALUE, Float.MAX_VALUE)).containsExactly(0.70710677f, 0.70710677f);
  }

  // Regression: #12853
  @Test
  void aMagnitudeBelowTheFloatReciprocalRangeKeepsTheDirection() {
    // 1/mag is beyond Float.MAX_VALUE below ~2.9e-39
    assertThat(normalize(Float.MIN_VALUE, 0f)).containsExactly(1f, 0f);
    assertThat(normalize(1.0e-40f, 1.0e-40f)).containsExactly(0.70710677f, 0.70710677f);
    assertThat(normalize(0f, -Float.MIN_VALUE)).containsExactly(0f, -1f);
  }

  // Regression: #12853
  @Test
  void ordinaryVectorsAreUnchanged() {
    assertThat(normalize(3f, 4f)).containsExactly(0.6f, 0.8f);
    assertThat(normalize(1.0e-30f, 1.0e-30f)).containsExactly(0.70710677f, 0.70710677f);
    assertThat(normalize(1.0e20f, 1.0e20f)).containsExactly(0.70710677f, 0.70710677f);
    // a zero vector has no direction: it comes back as it is
    assertThat(normalize(0f, 0f)).containsExactly(0f, 0f);
    final float[] result = VectorUtils.normalize(new float[] { 1f, 2f, 3f, 4f, 5f });
    assertThat(VectorUtils.magnitude(result)).isCloseTo(1f, within(1.0e-6f));
  }

  // Regression: #12853
  @Test
  void theDoubleOverloadsKeepTheDirectionOutsideTheRangeOfTheSquares() {
    // the squares overflow above ~1.3e154: the magnitude came back Infinity and the direction all zeros
    assertThat(VectorUtils.magnitude(new double[] { 3.0e200, 4.0e200 })).isCloseTo(5.0e200, withinPercentage(1.0e-12));
    assertThat(VectorUtils.normalize(new double[] { 3.0e200, -4.0e200 })).containsExactly(new double[] { 0.6, -0.8 }, within(1.0e-15));
    assertThat(VectorUtils.normalize(new double[] { Double.MAX_VALUE, Double.MAX_VALUE }))
        .containsExactly(new double[] { Math.sqrt(0.5), Math.sqrt(0.5) }, within(1.0e-15));

    // the squares underflow below ~1.5e-154: the magnitude came back 0 and the vector unchanged, or Infinity and NaN
    assertThat(VectorUtils.magnitude(new double[] { 3.0e-170, 4.0e-170 })).isCloseTo(5.0e-170, withinPercentage(1.0e-12));
    assertThat(VectorUtils.normalize(new double[] { 1.0e-170, 1.0e-170 }))
        .containsExactly(new double[] { Math.sqrt(0.5), Math.sqrt(0.5) }, within(1.0e-15));
    assertThat(VectorUtils.normalize(new double[] { Double.MIN_VALUE, 0.0 })).containsExactly(1.0, 0.0);
    assertThat(VectorUtils.normalize(new double[] { 0.0, -Double.MIN_VALUE })).containsExactly(0.0, -1.0);
  }

  // Regression: #12853
  @Test
  void theDoubleOverloadsAnswerOrdinaryAndDegenerateVectors() {
    assertThat(VectorUtils.magnitude(new double[] { 3.0, 4.0 })).isEqualTo(5.0);
    assertThat(VectorUtils.normalize(new double[] { 3.0, 4.0 })).containsExactly(0.6, 0.8);
    // a zero vector has no direction: it comes back as it is
    final double[] zero = { 0.0, 0.0 };
    assertThat(VectorUtils.magnitude(zero)).isEqualTo(0.0);
    assertThat(VectorUtils.normalize(zero)).isSameAs(zero);
    // a NaN or infinite component keeps the answer it always had
    assertThat(VectorUtils.magnitude(new double[] { Double.NaN, 1.0 })).isNaN();
    assertThat(VectorUtils.normalize(new double[] { Double.NaN, 1.0 })).containsExactly(Double.NaN, Double.NaN);
    assertThat(VectorUtils.magnitude(new double[] { Double.POSITIVE_INFINITY, 1.0 })).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(VectorUtils.normalize(new double[] { Double.POSITIVE_INFINITY, 1.0 })).containsExactly(Double.NaN, 0.0);
  }

  // Regression: #12853
  @Test
  void aSparseVectorBeyondTheFloatRangeKeepsTheDirection() {
    final SparseVector normalized = new SparseVector(new int[] { 0, 2 }, new float[] { 3.0e38f, -3.0e38f }, 3).normalize();
    assertThat(normalized.get(0)).isEqualTo(0.70710677f);
    assertThat(normalized.get(1)).isEqualTo(0f);
    assertThat(normalized.get(2)).isEqualTo(-0.70710677f);

    assertThat(new SparseVector(new int[] { 1 }, new float[] { 4f }, 2).normalize().get(1)).isEqualTo(1f);
    assertThat(new SparseVector(3).normalize().getNonZeroCount()).isZero();
  }

  private float[] normalize(final float... vector) {
    try (final ResultSet rs = database.query("sql", "SELECT vector.normalize(?) AS r", (Object) vector)) {
      return rs.next().getProperty("r");
    }
  }

  /*
   * Issue #12023: the scalar vector reductions formed each element product (or difference) in float, or summed in a float, so a
   * pair of vectors whose true inner product or distance is an ordinary float answered NaN, Infinity, or a sum that had stopped
   * growing. COSINE already widened before multiplying (#4583); the other reductions now do too, and a SIMD answer that came back
   * non-finite is recomputed in double.
   */
  // 9e38 - 9e38 + 35: each product overflows a float, the inner product is 35
  private static final float[] A = { 3.0e19f, 3.0e19f, 5.0f };

  private static final float[] B = { 3.0e19f, -3.0e19f, 7.0f };

  // Regression: #12023
  @Test
  void dotProductOfOverflowingProductsIsTheTrueInnerProduct() {
    assertThat(VectorUtils.dotProduct(A, B)).isEqualTo(35.0f);
  }

  // Regression: #12023
  @Test
  void dotProductOnTheSimdPathRecomputesANonFiniteAnswer() {
    // 4096 components and more take the JVector path, which multiplies in float
    final float[] a = new float[4096];
    final float[] b = new float[4096];
    System.arraycopy(A, 0, a, 0, A.length);
    System.arraycopy(B, 0, b, 0, B.length);
    assertThat(VectorUtils.dotProduct(a, b)).isEqualTo(35.0f);
  }

  // Regression: #12023
  @Test
  void aTrulyUnrepresentableInnerProductStaysInfinite() {
    // The control: when the true answer is beyond Float.MAX, Infinity IS the answer
    assertThat(VectorUtils.dotProduct(new float[] { 3.0e19f, 3.0e19f }, new float[] { 3.0e19f, 3.0e19f })).isInfinite();
  }

  // Regression: #12023
  @Test
  void l2DistanceWhoseSquareOverflowsIsTheTrueDistance() {
    // the squared difference 9e38 overflows a float, the distance 3e19 does not
    assertThat(VectorUtils.l2Distance(new float[] { 2.0e19f, 0f }, new float[] { -1.0e19f, 0f })).isCloseTo(3.0e19f,
        withinPercentage(0.0001));
    // the difference 4e38 itself overflows a float
    assertThat(VectorUtils.squaredL2DistanceDouble(new float[] { 2.0e38f }, new float[] { -2.0e38f })).isCloseTo(1.6e77,
        withinPercentage(0.0001));
  }

  // Regression: #12023
  @Test
  void l2DistanceOfOrdinaryVectorsIsUnchanged() {
    assertThat(VectorUtils.l2Distance(new float[] { 0f, 0f }, new float[] { 3f, 4f })).isEqualTo(5.0f);
  }

  // Regression: #12023
  @Test
  void manhattanDistanceKeepsGrowingPastTheFloatPrecisionOfItsRunningSum() {
    // 1e8 + 1000 x 1: a float running sum stays at 1e8 (its ulp there is 8), the distance is 100001000
    final float[] a = new float[1001];
    a[0] = 1.0e8f;
    for (int i = 1; i < a.length; i++)
      a[i] = 1f;
    assertThat(VectorUtils.manhattanDistance(a, new float[a.length])).isEqualTo(100001000f);
  }

  // Regression: #12023
  @Test
  void sparseDotProductAndMagnitudeWidenBeforeMultiplying() {
    final SparseVector a = new SparseVector(new int[] { 0, 1, 2 }, A, 3);
    final SparseVector b = new SparseVector(new int[] { 0, 1, 2 }, B, 3);
    assertThat(a.dotProduct(b)).isEqualTo(35.0f);
    // squared components 4e38 overflow a float, the magnitude 2e19 does not
    assertThat(new SparseVector(new int[] { 0 }, new float[] { 2.0e19f }, 1).magnitude()).isEqualTo(2.0e19f);
  }

  // Regression: #12023
  @Test
  void theReportedDotProduct() {
    assertThat(sql("SELECT vector.dotProduct(?, ?) AS r", A, B)).isEqualTo(35.0f);
  }

  // Regression: #12023
  @Test
  void l2Distance() {
    assertThat((float) sql("SELECT vector.l2Distance(?, ?) AS r", new float[] { 2.0e19f, 0f }, new float[] { -1.0e19f, 0f })).isCloseTo(3.0e19f, withinPercentage(0.0001));
  }

  // Regression: #12023
  @Test
  void l1DistanceAndItsManhattanAlias() {
    final float[] a = new float[1001];
    a[0] = 1.0e8f;
    for (int i = 1; i < a.length; i++)
      a[i] = 1f;
    assertThat(sql("SELECT vector.l1Distance(?, ?) AS r", a, new float[a.length])).isEqualTo(100001000f);
    assertThat(sql("SELECT vector.manhattanDistance(?, ?) AS r", a, new float[a.length])).isEqualTo(100001000f);
  }

  // Regression: #12023
  @Test
  void l1Norm() {
    final float[] a = new float[1001];
    a[0] = 1.0e8f;
    for (int i = 1; i < a.length; i++)
      a[i] = -1f;
    assertThat(sql("SELECT vector.l1Norm(?) AS r", (Object) a)).isEqualTo(100001000f);
  }

  // Regression: #12023
  @Test
  void multiScoreAverages() {
    // 3e38 + 3e38 overflows a float running sum, the average 1e38 does not
    final float[] scores = { 3.0e38f, 3.0e38f, -3.0e38f };
    assertThat(sql("SELECT vector.multiScore(?, 'AVG') AS r", (Object) scores)).isEqualTo(1.0e38f);
    assertThat(sql("SELECT vector.multiScore(?, 'WEIGHTED', ?) AS r", scores, new float[] { 1f, 1f, 1f })).isEqualTo(1.0e38f);
    // each score x weight product overflows a float, the weighted sum 35 over the weight sum 7 does not
    assertThat(sql("SELECT vector.multiScore(?, 'WEIGHTED', ?) AS r", A, B)).isEqualTo(5.0f);
    // the weight sum 6e38 overflows a float, the weighted average 1 does not
    assertThat(sql("SELECT vector.multiScore(?, 'WEIGHTED', ?) AS r", new float[] { 1f, 1f },
        new float[] { 3.0e38f, 3.0e38f })).isEqualTo(1.0f);
  }

  // Regression: #12023
  @Test
  void cypherVectorDistanceEuclideanSquared() {
    try (final ResultSet rs = database.query("opencypher", "RETURN vector_distance($a, $b, EUCLIDEAN_SQUARED) AS r",
        Map.of("a", new float[] { 2.0e19f }, "b", new float[] { -1.0e19f }))) {
      final double r = ((Number) rs.next().getProperty("r")).doubleValue();
      assertThat(r).isCloseTo(9.0e38, withinPercentage(0.0001));
    }
  }

  /*
   * Issue #13608: the Cypher {@code vector.norm} answers a double, but took it from the float magnitude, so a norm beyond
   * Float.MAX_VALUE answered Infinity and every other norm was rounded to float precision before it was widened back.
   */
  // Regression: #13608
  @Test
  void cypherVectorNormBeyondTheFloatRangeIsFinite() {
    // the norm of [3e38, 3e38] is about 4.24e38, a finite double
    final double norm = cypherNorm("RETURN vector.norm([3e38, 3e38]) AS r");
    assertThat(Double.isFinite(norm)).isTrue();
    assertThat(norm).isCloseTo(Math.sqrt(2.0) * 3.0e38f, withinPercentage(1.0e-12));
    assertThat(cypherNorm("RETURN vector.norm($v) AS r", new float[] { Float.MAX_VALUE, Float.MAX_VALUE }))
        .isCloseTo(Math.sqrt(2.0) * Float.MAX_VALUE, withinPercentage(1.0e-12));
  }

  // Regression: #13608
  @Test
  void cypherVectorNormKeepsTheDoublePrecision() {
    // the float magnitude widened back answered 1.4142135381698608
    assertThat(cypherNorm("RETURN vector.norm([1.0, 1.0]) AS r")).isEqualTo(Math.sqrt(2.0));
    assertThat(cypherNorm("RETURN vector.norm([3, 4]) AS r")).isEqualTo(5.0);
    assertThat(cypherNorm("RETURN vector.norm([0.0, 0.0]) AS r")).isEqualTo(0.0);
    assertThat(cypherNorm("RETURN vector.norm($v) AS r", new float[] { 1.0e-40f, 1.0e-40f }))
        .isCloseTo(Math.sqrt(2.0) * 1.0e-40f, withinPercentage(1.0e-12));
    try (final ResultSet rs = database.query("opencypher", "RETURN vector.norm(null) AS r")) {
      assertThat(rs.next().<Object>getProperty("r")).isNull();
    }
  }

  // Regression: #13608
  @Test
  void theDoubleMagnitudeOfAFloatVectorIsNotRoundedToAFloat() {
    assertThat(VectorUtils.magnitudeAsDouble(new float[] { 1f, 1f })).isEqualTo(Math.sqrt(2.0));
    assertThat(VectorUtils.magnitudeAsDouble(new float[] { 3.0e38f, -3.0e38f })).isCloseTo(Math.sqrt(2.0) * 3.0e38f,
        withinPercentage(1.0e-12));
    assertThat(VectorUtils.magnitudeAsDouble(new float[0])).isEqualTo(0.0);
    assertThat(VectorUtils.magnitudeAsDouble(new float[] { Float.NaN, 1f })).isNaN();
    // the float overload is unchanged: SQL vector.magnitude answers a float on purpose
    assertThat(VectorUtils.magnitude(new float[] { 1f, 1f })).isEqualTo((float) Math.sqrt(2.0));
  }

  private double cypherNorm(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Double>getProperty("r");
    }
  }

  private double cypherNorm(final String query, final float[] vector) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of("v", vector))) {
      return rs.next().<Double>getProperty("r");
    }
  }

  private Object sql(final String query, final Object... args) {
    try (final ResultSet rs = database.query("sql", query, args)) {
      return rs.next().getProperty("r");
    }
  }
}
