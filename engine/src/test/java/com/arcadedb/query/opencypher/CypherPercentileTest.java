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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code percentileCont()} and {@code percentileDisc()}: the type of the answer, the values they accept and the infinities.
 */
class CypherPercentileTest extends TestHelper {
  /*
   * Issue #13794: {@code percentileCont()} converted its answer to a double, so a percentile that lands exactly on one of the
   * values answered a Float where Neo4j 5.26 answers the value itself, with the type it had. An INTEGER input answers an INTEGER
   * in Neo4j, so a client that reads the type of the result saw a Float here.
   */

  // Regression: #13794
  @Test
  void percentileContOnAValueAnswersTheValueWithItsType() {
    final Object value = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Long.class);
    assertThat(value).isEqualTo(2L);
  }

  // Regression: #13794
  @Test
  void percentileContOnTheFirstAndTheLastValueAnswersThemWithTheirType() {
    final Object first = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 0.0) AS v");
    final Object last = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 1.0) AS v");

    assertThat(first).isInstanceOf(Long.class).isEqualTo(1L);
    assertThat(last).isInstanceOf(Long.class).isEqualTo(3L);
  }

  // Regression: #13794
  @Test
  void percentileContBetweenTwoValuesStillInterpolates() {
    final Object value = single("UNWIND [1,2,3,4] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Double.class);
    assertThat(value).isEqualTo(2.5);
  }

  // Regression: #13794
  @Test
  void percentileContOfDoublesAnswersADouble() {
    final Object value = single("UNWIND [1.0,2.0,3.0] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Double.class);
    assertThat(value).isEqualTo(2.0);
  }

  // Regression: #13794
  @Test
  void percentileDiscAnswersTheSameTypeAsPercentileCont() {
    final Object disc = single("UNWIND [1,2,3] AS x RETURN percentileDisc(x, 0.5) AS v");
    final Object cont = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(disc).isInstanceOf(Long.class).isEqualTo(2L);
    assertThat(cont).isInstanceOf(Long.class).isEqualTo(2L);
  }

  // Regression: #13794
  @Test
  void aPercentileThatFallsBetweenTwoValuesStaysADouble() {
    // The interpolation of [2,4] is 3.0: a whole number that is not one of the values, so it stays a double.
    final Object value = single("UNWIND [2,4] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Double.class);
    assertThat(value).isEqualTo(3.0);
  }

  // Regression: #13794
  @Test
  void aLongPastTheDoublePrecisionKeepsItsLowDigits() {
    // The value itself is answered, so a LONG past 2^53 is not the double it rounds to (#12699).
    final Object value = single(
        "UNWIND [1500000000000000001,1500000000000000002,1500000000000000003] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Long.class);
    assertThat(value).isEqualTo(1500000000000000002L);
  }

  // Regression: #13794
  @Test
  void aStoredIntegerShortOrByteAnswersACypherInteger() {
    storeTypedValues();

    for (final String property : new String[] { "i", "s", "b" })
      for (final String function : new String[] { "percentileCont", "percentileDisc" }) {
        final Object value = single("MATCH (n:Measure) RETURN " + function + "(n." + property + ", 0.5) AS v");
        assertThat(value).as(function + "(n." + property + ")").isInstanceOf(Long.class).isEqualTo(2L);
      }
  }

  // Regression: #13794
  @Test
  void aStoredFloatOrDecimalAnswersACypherFloat() {
    storeTypedValues();

    for (final String property : new String[] { "f", "d" })
      for (final String function : new String[] { "percentileCont", "percentileDisc" }) {
        final Object value = single("MATCH (n:Measure) RETURN " + function + "(n." + property + ", 0.5) AS v");
        assertThat(value).as(function + "(n." + property + ")").isInstanceOf(Double.class).isEqualTo(2.5);
      }
  }

  // Regression: #13794
  @Test
  void anInterpolatedPercentileOfStoredIntegersIsADouble() {
    storeTypedValues();

    final Object value = single("MATCH (n:Measure) RETURN percentileCont(n.i, 0.25) AS v");

    assertThat(value).isInstanceOf(Double.class).isEqualTo(1.5);
  }

  /*
   * Issue #13832: {@code percentileCont()} and {@code percentileDisc()} kept a value only {@code if (value instanceof Number)} and
   * ignored the rest, so a string, a boolean or a list among the values was dropped and the answer was a number computed from the
   * other values, or null. Neo4j 5.26 raises a type error for a value that is not a number and skips a null; {@code sum()} and
   * {@code avg()} were made to do the same by issue #5799.
   */

  // Regression: #13832
  @Test
  void aStringAmongTheValuesIsATypeError() {
    assertThatThrownBy(() -> single("UNWIND [1, 'a', 3] AS x RETURN percentileCont(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("UNWIND [1, 'a', 3] AS x RETURN percentileDisc(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
  }

  // Regression: #13832
  @Test
  void aBooleanOrAListAmongTheValuesIsATypeError() {
    assertThatThrownBy(() -> single("UNWIND [1, true, 3] AS x RETURN percentileCont(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("UNWIND [1, [2], 3] AS x RETURN percentileDisc(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
  }

  // Regression: #13832
  @Test
  void aStoredNonNumericPropertyIsATypeErrorNotNull() {
    database.command("opencypher", "CREATE (:Issue13832 {s: 'abc', b: true})");

    assertThatThrownBy(() -> single("MATCH (x:Issue13832) RETURN percentileCont(x.s, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("MATCH (x:Issue13832) RETURN percentileDisc(x.b, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
  }

  // Regression: #13832
  @Test
  void aNullIsStillSkipped() {
    assertThat(single("UNWIND [1, null, 3] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(2.0);
    assertThat(single("UNWIND [1, null, 3] AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(1L);
    assertThat(single("UNWIND [null, null] AS x RETURN percentileCont(x, 0.5) AS v")).isNull();
  }

  // Regression: #13832
  @Test
  void numbersOfEveryKindKeepAnswering() {
    assertThat(single("UNWIND [1, 2, 3, 4] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(2.5);
    assertThat(single("UNWIND [1.5, 2.5, 3.5] AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(2.5);
    assertThat(single("UNWIND [3, 1, 2] AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(2L);
  }

  /*
   * Issue #14069: {@code percentileCont()} interpolated as {@code lower + fraction * (upper - lower)}, which is {@code NaN} when the
   * two neighbours are the same infinity ({@code inf - inf}) or when the lower one is {@code -Infinity}
   * ({@code -inf + inf}). Neo4j answers the infinity there, and {@code NaN} only between {@code -Infinity} and {@code +Infinity}.
   */

  // Regression: #14069
  @Test
  void betweenTwoEqualInfinitiesAnswersTheInfinity() {
    assertThat(singleQuery("UNWIND [1/0.0, 1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(singleQuery("UNWIND [-1/0.0, -1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.NEGATIVE_INFINITY);
  }

  // Regression: #14069
  @Test
  void nextToANegativeInfinityAnswersTheInfinity() {
    assertThat(singleQuery("UNWIND [-1/0.0, 5.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(singleQuery("UNWIND [-1/0.0, 1.0, 2.0] AS x RETURN percentileCont(x, 0.25) AS v")).isEqualTo(Double.NEGATIVE_INFINITY);
  }

  // Regression: #14069
  @Test
  void nextToAPositiveInfinityStillAnswersTheInfinity() {
    assertThat(singleQuery("UNWIND [5.0, 1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(singleQuery("UNWIND [1.0, 2.0, 1/0.0] AS x RETURN percentileCont(x, 0.75) AS v")).isEqualTo(Double.POSITIVE_INFINITY);
  }

  // Regression: #14069
  @Test
  void betweenOppositeInfinitiesIsStillNaN() {
    assertThat(singleQuery("UNWIND [-1/0.0, 1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.NaN);
  }

  // Regression: #14069
  @Test
  void finiteValuesStillInterpolate() {
    assertThat(singleQuery("UNWIND [1.0, 2.0, 4.0] AS x RETURN percentileCont(x, 0.75) AS v")).isEqualTo(3.0);
    assertThat(singleQuery("UNWIND [1, 2, 3, 4] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(2.5);
    assertThat(singleQuery("UNWIND [0.1, 0.2, 0.3] AS x RETURN percentileCont(x, 0.3) AS v")).isEqualTo(0.1 + 0.6 * (0.2 - 0.1));
  }

  /*
   * Issue #13910: {@code percentileDisc()} converted only a {@code Long} or an {@code Integer} result with {@code longValue()}, so over a property
   * declared SHORT or BYTE (a {@code Short} or a {@code Byte}) it answered a float, {@code 10.0}, where the same value in an INTEGER, a LONG or an
   * undeclared property answers {@code 10}.
   */

  // Regression: #13910
  @Test
  void percentileDiscOverAShortOrAByteAnswersAnInteger() {
    final var type = database.getSchema().createVertexType("Scores");
    type.createProperty("s", Type.SHORT);
    type.createProperty("b", Type.BYTE);
    database.transaction(() -> {
      for (final int n : new int[] { 40, 10, 30, 20 })
        database.newVertex("Scores").set("s", (short) n).set("b", (byte) n).save();
    });

    for (final String property : new String[] { "s", "b" }) {
      assertThat(singleQuery("MATCH (n:Scores) RETURN percentileDisc(n." + property + ", 0.0) AS v")).as(property).isEqualTo(10L);
      assertThat(singleQuery("MATCH (n:Scores) RETURN percentileDisc(n." + property + ", 0.5) AS v")).as(property).isEqualTo(20L);
      assertThat(singleQuery("MATCH (n:Scores) RETURN percentileDisc(n." + property + ", 1.0) AS v")).as(property).isEqualTo(40L);
    }
  }

  /**
   * Three vertices whose properties are stored with the Java types the schema gives them: Integer, Short, Byte, Float and
   * BigDecimal. Cypher has only INTEGER (a long) and FLOAT (a double), so a percentile must not hand them back as they are.
   */
  private void storeTypedValues() {
    final VertexType type = database.getSchema().createVertexType("Measure");
    type.createProperty("i", Type.INTEGER);
    type.createProperty("s", Type.SHORT);
    type.createProperty("b", Type.BYTE);
    type.createProperty("f", Type.FLOAT);
    type.createProperty("d", Type.DECIMAL);
    database.transaction(() -> {
      for (int k = 1; k <= 3; k++)
        database.newVertex("Measure").set("i", k).set("s", (short) k).set("b", (byte) k).set("f", k + 0.5f)
            .set("d", new BigDecimal(k + ".5")).save();
    });
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }

  private Object singleQuery(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).as("no row for: %s", query).isTrue();
      return rs.next().getProperty("v");
    }
  }
}
