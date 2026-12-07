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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13794: {@code percentileCont()} converted its answer to a double, so a percentile that lands exactly on one of the
 * values answered a Float where Neo4j 5.26 answers the value itself, with the type it had. An INTEGER input answers an INTEGER
 * in Neo4j, so a client that reads the type of the result saw a Float here.
 */
class Issue13794PercentileContResultTypeTest extends TestHelper {

  @Test
  void percentileContOnAValueAnswersTheValueWithItsType() {
    final Object value = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Long.class);
    assertThat(value).isEqualTo(2L);
  }

  @Test
  void percentileContOnTheFirstAndTheLastValueAnswersThemWithTheirType() {
    final Object first = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 0.0) AS v");
    final Object last = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 1.0) AS v");

    assertThat(first).isInstanceOf(Long.class).isEqualTo(1L);
    assertThat(last).isInstanceOf(Long.class).isEqualTo(3L);
  }

  @Test
  void percentileContBetweenTwoValuesStillInterpolates() {
    final Object value = single("UNWIND [1,2,3,4] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Double.class);
    assertThat(value).isEqualTo(2.5);
  }

  @Test
  void percentileContOfDoublesAnswersADouble() {
    final Object value = single("UNWIND [1.0,2.0,3.0] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Double.class);
    assertThat(value).isEqualTo(2.0);
  }

  @Test
  void percentileDiscAnswersTheSameTypeAsPercentileCont() {
    final Object disc = single("UNWIND [1,2,3] AS x RETURN percentileDisc(x, 0.5) AS v");
    final Object cont = single("UNWIND [1,2,3] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(disc).isInstanceOf(Long.class).isEqualTo(2L);
    assertThat(cont).isInstanceOf(Long.class).isEqualTo(2L);
  }

  @Test
  void aPercentileThatFallsBetweenTwoValuesStaysADouble() {
    // The interpolation of [2,4] is 3.0: a whole number that is not one of the values, so it stays a double.
    final Object value = single("UNWIND [2,4] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Double.class);
    assertThat(value).isEqualTo(3.0);
  }

  @Test
  void aLongPastTheDoublePrecisionKeepsItsLowDigits() {
    // The value itself is answered, so a LONG past 2^53 is not the double it rounds to (#12699).
    final Object value = single(
        "UNWIND [1500000000000000001,1500000000000000002,1500000000000000003] AS x RETURN percentileCont(x, 0.5) AS v");

    assertThat(value).isInstanceOf(Long.class);
    assertThat(value).isEqualTo(1500000000000000002L);
  }

  @Test
  void aStoredIntegerShortOrByteAnswersACypherInteger() {
    storeTypedValues();

    for (final String property : new String[] { "i", "s", "b" })
      for (final String function : new String[] { "percentileCont", "percentileDisc" }) {
        final Object value = single("MATCH (n:Measure) RETURN " + function + "(n." + property + ", 0.5) AS v");
        assertThat(value).as(function + "(n." + property + ")").isInstanceOf(Long.class).isEqualTo(2L);
      }
  }

  @Test
  void aStoredFloatOrDecimalAnswersACypherFloat() {
    storeTypedValues();

    for (final String property : new String[] { "f", "d" })
      for (final String function : new String[] { "percentileCont", "percentileDisc" }) {
        final Object value = single("MATCH (n:Measure) RETURN " + function + "(n." + property + ", 0.5) AS v");
        assertThat(value).as(function + "(n." + property + ")").isInstanceOf(Double.class).isEqualTo(2.5);
      }
  }

  @Test
  void anInterpolatedPercentileOfStoredIntegersIsADouble() {
    storeTypedValues();

    final Object value = single("MATCH (n:Measure) RETURN percentileCont(n.i, 0.25) AS v");

    assertThat(value).isInstanceOf(Double.class).isEqualTo(1.5);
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
}
