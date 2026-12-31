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
package com.arcadedb.gremlin;

import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;
import org.apache.tinkerpop.gremlin.structure.T;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13174: Gremlin compares a stored {@code 0.1f} with the double {@code 0.1} as doubles (the float widens to
 * 0.10000000149011612, which is greater than 0.1), so {@code has(k, gt(0.1d))} keeps the row. The index converts a bound to the
 * type of its key first, which rounds a double bound to the nearest float (0.1d becomes 0.1f, and 1.0E-320d a zero), and a strict
 * cursor is exclusive at the converted key, so it dropped the stored 0.1f. A strict bound the key conversion moves is read
 * inclusive (the {@code HasStep} that stays after the step re-checks the exact predicate), and one the conversion keeps (0.5d, which
 * is exactly a float) keeps the exclusive cursor, which is cheaper. The index answer must equal the scan answer.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13174FloatKeyDoubleBoundIndexTest {
  private ArcadeGraph graph;

  @BeforeEach
  void setup() {
    graph = ArcadeGraph.open("./target/test-issue13174");
    createTypes("F", "FLOAT", 0.0f, 0.1f, 0.5f, 1.0f);
    // 2^24 is the last integer a float holds next to its successor; the infinities are the keys a bound beyond a float rounds to
    createTypes("FX", "FLOAT", 16777216f, Float.MAX_VALUE, -Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY);
    // 0.1000000005d lies between 0.1d and the double that 0.1f widens to (0.10000000149011612), the key no bound read as 0.1d reaches
    createTypes("D", "DOUBLE", 0.1d, 0.1000000005d, (double) 0.1f, 1.0E20d, 9007199254740992d);
    graph.tx().commit();
  }

  private void createTypes(final String name, final String keyType, final Object... values) {
    for (final boolean indexed : new boolean[] { false, true }) {
      final String type = name + (indexed ? "_idx" : "_scan");
      graph.getDatabase().command("sql", "CREATE VERTEX TYPE " + type).close();
      graph.getDatabase().command("sql", "CREATE PROPERTY " + type + ".x " + keyType).close();
      if (indexed)
        graph.getDatabase().command("sql", "CREATE INDEX ON " + type + " (x) NOTUNIQUE").close();
      for (final Object v : values)
        graph.addVertex(T.label, type, "x", v);
    }
  }

  @AfterEach
  void teardown() {
    graph.drop();
  }

  private List<String> run(final String type, final P<?> predicate) {
    final List<String> result = new ArrayList<>();
    for (final Object o : graph.traversal().V().hasLabel(type).has("x", (P) predicate).values("x").toList())
      result.add(String.valueOf(o));
    result.sort(null);
    return result;
  }

  private void assertIndexAnswersLikeTheScan(final String name, final P<?>... predicates) {
    for (final P<?> p : predicates)
      assertThat(run(name + "_idx", p)).as(name + " " + p).isEqualTo(run(name + "_scan", p));
  }

  /** The three rows of the report. */
  @Test
  void aDoubleBoundOnAFloatKeyKeepsTheRowsOfTheScan() {
    assertThat(run("F_scan", P.gt(0.1d))).containsExactly("0.1", "0.5", "1.0");
    assertThat(run("F_idx", P.gt(0.1d))).containsExactly("0.1", "0.5", "1.0");

    assertThat(run("F_scan", P.lt(1.0E-320d))).containsExactly("0.0");
    assertThat(run("F_idx", P.lt(1.0E-320d))).containsExactly("0.0");

    assertThat(run("F_scan", P.gt(-1.0E-320d))).containsExactly("0.0", "0.1", "0.5", "1.0");
    assertThat(run("F_idx", P.gt(-1.0E-320d))).containsExactly("0.0", "0.1", "0.5", "1.0");
  }

  @Test
  void theIndexAnswersLikeTheScanForEveryPredicateOnAFloatKey() {
    final double belowAFloat = Math.nextDown((double) 0.1f);
    final double aboveAFloat = Math.nextUp((double) 0.1f);
    assertIndexAnswersLikeTheScan("F", P.gt(0.1d), P.gte(0.1d), P.lt(0.1d), P.lte(0.1d), P.eq(0.1d), P.gt(0.1f), P.gte(0.1f),
        P.lt(0.1f), P.lte(0.1f), P.eq(0.1f), P.gt(belowAFloat), P.lt(belowAFloat), P.gt(aboveAFloat), P.lt(aboveAFloat),
        P.gt(0.5d), P.gte(0.5d), P.lt(0.5d), P.lte(0.5d), P.eq(0.5d), P.gt(1.0d), P.lt(1.0d), P.gt(0.9d), P.lt(0.9d), P.gt(0.0d),
        P.lt(0.0d), P.gt(-0.0d), P.lt(-0.0d), P.gt(1.0E-320d), P.gte(1.0E-320d), P.lt(1.0E-320d), P.lte(1.0E-320d), P.gt(-1.0E-320d),
        P.gte(-1.0E-320d), P.lt(-1.0E-320d), P.lte(-1.0E-320d), P.gt(0), P.lt(1), P.gt(1), P.lt(0), P.gt(1L), P.lt(1L), P.gt(2), P.lt(2),
        P.gt(Double.NaN), P.lt(Double.NaN));
  }

  /** A bound that is not a double or a float is read by Gremlin as a decimal or an integer the key conversion rounds too. */
  @Test
  void aDecimalOrLongBoundOnAFloatKeyKeepsTheRowsOfTheScan() {
    final BigDecimal almostAFloat = new BigDecimal("0.10000000000000000001");
    assertIndexAnswersLikeTheScan("F", P.gt(new BigDecimal("0.1")), P.gte(new BigDecimal("0.1")), P.lt(new BigDecimal("0.1")),
        P.lte(new BigDecimal("0.1")), P.gt(almostAFloat), P.lt(almostAFloat), P.gt(new BigDecimal("0.5")), P.lt(new BigDecimal("0.5")),
        P.gt(BigInteger.ONE), P.lt(BigInteger.ONE), P.gt(BigInteger.ZERO), P.lt(BigInteger.ZERO));
    assertThat(run("FX_scan", P.lt(16777217L))).containsExactly("-3.4028235E38", "-Infinity", "1.6777216E7");
    assertIndexAnswersLikeTheScan("FX", P.gt(16777217L), P.gte(16777217L), P.lt(16777217L), P.lte(16777217L), P.gt(16777215L),
        P.lt(16777215L), P.gt(16777216L), P.lt(16777216L), P.gt(16777217), P.lt(16777217), P.gt(16777216), P.lt(16777216),
        P.gt(Long.MAX_VALUE), P.lt(Long.MAX_VALUE), P.gt(Long.MIN_VALUE), P.lt(Long.MIN_VALUE));
  }

  /**
   * A finite double beyond the range of a float is rounded to an infinity by the key conversion, which no stored finite key
   * equals: the strict cursor would read nothing, or stop at the wrong key, where the scan compares the numbers themselves.
   */
  @Test
  void aDoubleBoundBeyondTheRangeOfAFloatKeepsTheRowsOfTheScan() {
    assertThat(run("FX_scan", P.gt(1.0E300d))).containsExactly("Infinity");
    assertThat(run("FX_scan", P.lt(-1.0E300d))).containsExactly("-Infinity");
    assertIndexAnswersLikeTheScan("FX", P.gt(1.0E300d), P.gte(1.0E300d), P.lt(1.0E300d), P.lte(1.0E300d), P.gt(-1.0E300d),
        P.gte(-1.0E300d), P.lt(-1.0E300d), P.lte(-1.0E300d), P.gt(Double.MAX_VALUE), P.lt(Double.MAX_VALUE), P.gt(-Double.MAX_VALUE),
        P.lt(-Double.MAX_VALUE), P.gt(Double.POSITIVE_INFINITY), P.lt(Double.POSITIVE_INFINITY), P.gt(Double.NEGATIVE_INFINITY),
        P.lt(Double.NEGATIVE_INFINITY), P.gt((double) Float.MAX_VALUE), P.lt((double) Float.MAX_VALUE), P.gt(16777216d),
        P.lt(16777216d), P.gt(16777217d), P.lt(16777217d));
  }

  /**
   * Gremlin widens the bits of a float bound (0.1f is 0.10000000149011612) where the key conversion re-reads its decimal (0.1): a
   * cursor opened at 0.1, inclusive or not, never reaches the stored 0.1000000005 that is below the bound for Gremlin, and an
   * equality of the float found the 0.1 instead of the double it equals.
   */
  @Test
  void aFloatBoundOnADoubleKeyKeepsTheRowsOfTheScan() {
    assertThat(run("D_scan", P.lt(0.1f))).containsExactly("0.1", "0.1000000005");
    assertThat(run("D_scan", P.eq(0.1f))).containsExactly("0.10000000149011612");
    assertThat(run("D_idx", P.lt(0.1f))).containsExactly("0.1", "0.1000000005");
    assertThat(run("D_idx", P.eq(0.1f))).containsExactly("0.10000000149011612");
    assertIndexAnswersLikeTheScan("D", P.gt(0.1f), P.gte(0.1f), P.lt(0.1f), P.lte(0.1f), P.eq(0.1f), P.gt(0.5f), P.lt(0.5f),
        P.eq(0.5f), P.gt(1.0f), P.lt(1.0f), P.gt(1.0E20f), P.lt(1.0E20f), P.eq(1.0E20f), P.gt(Float.MAX_VALUE),
        P.lt(Float.MAX_VALUE), P.gt(Float.POSITIVE_INFINITY), P.lt(Float.NEGATIVE_INFINITY));
  }

  /** A double key reads a bound a double holds exactly, and Gremlin widens a decimal or a big integer rather than rounding it. */
  @Test
  void aDecimalOrBigBoundOnADoubleKeyKeepsTheRowsOfTheScan() {
    final BigDecimal aboveTheDouble = new BigDecimal("0.10000000000000000001");
    final BigInteger aboveTheBigDouble = new BigInteger("100000000000000000001");
    assertIndexAnswersLikeTheScan("D", P.gt(0.1d), P.gte(0.1d), P.lt(0.1d), P.lte(0.1d), P.eq(0.1d), P.gt(new BigDecimal("0.1")),
        P.lt(new BigDecimal("0.1")), P.gt(aboveTheDouble), P.lt(aboveTheDouble), P.gte(aboveTheDouble), P.lte(aboveTheDouble),
        P.gt(aboveTheBigDouble), P.lt(aboveTheBigDouble), P.gte(aboveTheBigDouble), P.lte(aboveTheBigDouble), P.gt(9007199254740993L),
        P.lt(9007199254740993L), P.gt(9007199254740992L), P.lt(9007199254740992L), P.gt(0.1f), P.lt(0.1f), P.gt(1), P.lt(1));
  }

  /**
   * The step is a candidate generator, and a candidate costs a record load before the {@code HasStep} drops it: a bound the key
   * holds exactly keeps the exclusive cursor, and only a bound the conversion moves reads the key it rounds to.
   */
  @Test
  void aBoundTheFloatKeyHoldsExactlyReadsNoCandidateOfItsOwnKey() {
    // 0.5d, 1.0d, 0 and 1 are floats: gt reads the keys above them only, as lt reads the keys below
    assertThat(candidatesOf("F_idx", P.gt(0.5d))).isEqualTo(1);
    assertThat(candidatesOf("F_idx", P.lt(0.5d))).isEqualTo(2);
    assertThat(candidatesOf("F_idx", P.gt(0.5f))).isEqualTo(1);
    assertThat(candidatesOf("F_idx", P.lt(0.5f))).isEqualTo(2);
    assertThat(candidatesOf("F_idx", P.gt(1.0d))).isEqualTo(0);
    assertThat(candidatesOf("F_idx", P.gt(1))).isEqualTo(0);
    assertThat(candidatesOf("F_idx", P.lt(1))).isEqualTo(3);
    // 0.1d is not a float: the key it rounds to is read, for the stored 0.1f that is above it
    assertThat(candidatesOf("F_idx", P.gt(0.1d))).isEqualTo(3);
    assertThat(candidatesOf("F_idx", P.lt(0.1d))).isEqualTo(2);
  }

  /** A double key holds a double, a long and a float bound exactly (the float is widened to the double Gremlin compares). */
  @Test
  void aBoundTheDoubleKeyHoldsExactlyReadsNoCandidateOfItsOwnKey() {
    assertThat(candidatesOf("D_idx", P.gt(0.1d))).isEqualTo(4);
    assertThat(candidatesOf("D_idx", P.gt(0.1000000005d))).isEqualTo(3);
    assertThat(candidatesOf("D_idx", P.gt(1))).isEqualTo(2);
    assertThat(candidatesOf("D_idx", P.gt(0.5f))).isEqualTo(2);
    // 0.1f is the third key as a double: the keys above it are read, not it
    assertThat(candidatesOf("D_idx", P.gt(0.1f))).isEqualTo(2);
    assertThat(candidatesOf("D_idx", P.lt(0.1f))).isEqualTo(2);
    // a decimal is rounded to a double by the conversion: the key it rounds to is read
    assertThat(candidatesOf("D_idx", P.gt(new BigDecimal("0.1")))).isEqualTo(5);
  }

  /** The candidates the index step emits for {@code has(x, predicate)}, before the {@code HasStep} that follows it drops any. */
  private int candidatesOf(final String type, final P<?> predicate) {
    final Traversal.Admin<?, ?> traversal = graph.traversal().V().hasLabel(type).has("x", (P) predicate).asAdmin();
    traversal.applyStrategies();
    final List<ArcadeFilterByIndexStep> steps = TraversalHelper.getStepsOfClass(ArcadeFilterByIndexStep.class, traversal);
    // THE STEP MUST BE THERE, OR THE COUNT BELOW SAYS NOTHING ABOUT THE INDEX
    assertThat(steps).as(type + " " + predicate).hasSize(1);
    final ArcadeFilterByIndexStep<?, ?> step = steps.get(0);
    int candidates = 0;
    while (step.hasNext()) {
      step.next();
      ++candidates;
    }
    step.close();
    return candidates;
  }
}
