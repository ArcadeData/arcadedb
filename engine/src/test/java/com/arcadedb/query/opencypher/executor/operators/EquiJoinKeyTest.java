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
package com.arcadedb.query.opencypher.executor.operators;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The hash key of a text a join pairs rows by (#15778). */
class EquiJoinKeyTest {

  /** A text no declaration reads as a number or a boolean is hashed as itself, whatever its first character. */
  @Test
  void anOrdinaryTextIsHashedAsItself() {
    for (final String text : List.of("1st", "12-abc", "90210-1234", "3f2504e0-4f89-11d3-9a0c-0305e82c3301", "1.2.3", "abc", "", "+",
        "-x", ".", "1e", "true story"))
      assertThat(EquiJoinKey.canonicalValue(text)).as(text).isEqualTo(text);
  }

  /** A text in the shape a number or a boolean is stored as is hashed as that value. */
  @Test
  void aCanonicalTextIsHashedAsItsValue() {
    assertThat(EquiJoinKey.canonicalValue("1")).isEqualTo(1.0);
    assertThat(EquiJoinKey.canonicalValue("01")).isEqualTo(1.0);
    assertThat(EquiJoinKey.canonicalValue("15E-1")).isEqualTo(1.5);
    assertThat(EquiJoinKey.canonicalValue("-0")).isEqualTo(0.0);
    assertThat(EquiJoinKey.canonicalValue("true")).isEqualTo(true);
  }

  /** The shape check says a text is a number exactly when Double.parseDouble reads it, so no text is parsed to find out. */
  @Test
  void theShapeOfANumberIsWhatDoubleParseDoubleReads() {
    final List<String> corpus = List.of("+1", "01", " 2", " 1.5", "+1.5", "1.5e0", "15E-1", ".15e1", "1.", "TRUE", "False", "1st",
        "12-abc", "90210-1234", "3f2504e0-4f89-11d3-9a0c-0305e82c3301", "1.2.3", "abc", "", "+", "-x", ".", "1e", "1e+", "1_000",
        "0x1p3", "0x1.8p1", "0x1", ".e1", "1..2", "--1", "+-1", "1d", "1f ", " 1 ", "1.5e0d", "Infinity", "-Infinity", "+NaN", "NaN",
        "NaNd", "0X.8P-1f", "0x.p1", "0xp1", "1e-5", "1E+05D", "e1", "1.e2", "-.5", "1.5x", "\t1\n", "1 2", "0xG1p1", "1p3", "0x1p",
        "1F", "-0", "00012", "99999999999999999999999");
    for (final String text : corpus)
      assertThat(EquiJoinKey.readsAsDouble(text)).as("'%s'", text).isEqualTo(parses(text));
    // a UUID or a code is no number by its shape: nothing is parsed for it
    for (final String text : List.of("3f2504e0-4f89-11d3-9a0c-0305e82c3301", "12-abc", "90210-1234", "1st"))
      assertThat(EquiJoinKey.readsAsDouble(text)).as(text).isFalse();
  }

  private static boolean parses(final String text) {
    try {
      Double.parseDouble(text);
      return true;
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  /**
   * A text a declaration reads as a number or a boolean out of that shape is hashed as the value the declaration reads it as, so it
   * lands in the bucket of the values it can equal; the comparison above the join rejects the extra pairs the bucket holds ('+1'
   * against a STRING '1'). A text that reads as NaN equals no number, and is hashed as itself (#15778).
   */
  @Test
  void aTextADeclarationReadsOutOfCanonicalShapeIsHashedAsItsValue() {
    assertThat(EquiJoinKey.canonicalValue("+1")).isEqualTo(1.0);
    assertThat(EquiJoinKey.canonicalValue(" 2")).isEqualTo(2.0);
    assertThat(EquiJoinKey.canonicalValue(" 42")).isEqualTo(42.0);
    assertThat(EquiJoinKey.canonicalValue(" 1.5")).isEqualTo(1.5);
    assertThat(EquiJoinKey.canonicalValue("+1.5")).isEqualTo(1.5);
    assertThat(EquiJoinKey.canonicalValue("1.5e0")).isEqualTo(1.5);
    assertThat(EquiJoinKey.canonicalValue(".15e1")).isEqualTo(1.5);
    assertThat(EquiJoinKey.canonicalValue("1.")).isEqualTo(1.0);
    assertThat(EquiJoinKey.canonicalValue("5.")).isEqualTo(5.0);
    assertThat(EquiJoinKey.canonicalValue("30d")).isEqualTo(30.0);
    assertThat(EquiJoinKey.canonicalValue("+0")).isEqualTo(0.0);
    assertThat(EquiJoinKey.canonicalValue("-0.0e0")).isEqualTo(0.0);
    assertThat(EquiJoinKey.canonicalValue("+14155552671")).isEqualTo(14155552671.0);
    assertThat(EquiJoinKey.canonicalValue("-Infinity ")).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(EquiJoinKey.canonicalValue("TRUE")).isEqualTo(true);
    assertThat(EquiJoinKey.canonicalValue("False")).isEqualTo(false);
    assertThat(EquiJoinKey.canonicalValue(" true")).isEqualTo(true);
    assertThat(EquiJoinKey.canonicalValue("NaN")).isEqualTo("NaN");
    assertThat(EquiJoinKey.canonicalValue("+NaN")).isEqualTo("+NaN");
    // no text of this shape is left unhashable: the hash join never pairs it with every row of the other side
    for (final String text : List.of("+1", " 2", " 1.5", "+1.5", "1.5e0", ".15e1", "1.", "TRUE", "False", " true", "NaN", "-Infinity ",
        "0x1p3", "1F", "\t1\n"))
      assertThat(EquiJoinKey.canonicalValue(text)).as("'%s'", text).isNotSameAs(EquiJoinKey.UNHASHABLE);
  }

  /**
   * Regression: #16132. A long equals the double it rounds to, which narrows once more: next to the midpoint of two floats the two narrow
   * to different ones, so the long, and its text, have no key by float. Everywhere else they share the key of the double.
   */
  @Test
  void aLongThatNarrowsToAnotherFloatThanItsDoubleIsNotHashedByFloat() {
    final EquiJoinKey.FloatReading declared = EquiJoinKey.FloatReading.DECLARED;
    final long pastMidpoint = (1L << 60) + (1L << 36) + 1;
    assertThat((float) pastMidpoint).isNotEqualTo((float) (double) pastMidpoint);
    assertThat(EquiJoinKey.canonicalValue(pastMidpoint, declared)).isSameAs(EquiJoinKey.UNHASHABLE);
    assertThat(EquiJoinKey.canonicalValue("" + pastMidpoint, declared)).isSameAs(EquiJoinKey.UNHASHABLE);
    // Past the range of a float a text equals the infinity a FLOAT declaration reads it as, and the double a DOUBLE one does
    for (final Object value : List.of("1e300", "1" + "0".repeat(300), BigInteger.TEN.pow(300)))
      assertThat(EquiJoinKey.canonicalValue(value, declared)).as("%s", value).isSameAs(EquiJoinKey.UNHASHABLE);
    assertThat(EquiJoinKey.canonicalValue("Infinity", declared)).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(EquiJoinKey.canonicalValue(1L << 60, declared)).isEqualTo(EquiJoinKey.canonicalValue((double) (1L << 60), declared));
  }

  /**
   * A key with a FLOAT-declared side keys a text and a double by the float they round to, the key of the FLOAT they equal; without
   * the declaration the text of an integer keeps its exact key (#15778).
   */
  @Test
  void aTextIsKeyedByItsFloatReadingWhereAFloatDeclarationReadsIt() {
    final EquiJoinKey.FloatReading declared = EquiJoinKey.FloatReading.DECLARED;
    final Object tenth = EquiJoinKey.canonicalValue(0.1f, declared);
    assertThat(tenth).isEqualTo((double) 0.1f);
    for (final Object value : List.of("0.1000000001", " 0.1000000001", "+0.1000000001", "1.000000001e-1", "0.1000000001f", "0.1",
        0.1000000001, 0.1))
      assertThat(EquiJoinKey.canonicalValue(value, declared)).as("'%s'", value).isEqualTo(tenth);
    assertThat(EquiJoinKey.canonicalValue("+123456789", declared)).isEqualTo(EquiJoinKey.canonicalValue(1.23456792E8f, declared));
    assertThat(EquiJoinKey.canonicalValue("-0.0", declared)).isEqualTo(0.0);
    assertThat(EquiJoinKey.canonicalValue("x", declared)).isEqualTo("x");
    assertThat(EquiJoinKey.canonicalValue("NaN", declared)).isEqualTo("NaN");
    assertThat(EquiJoinKey.canonicalValue(Double.NaN, declared)).isSameAs(EquiJoinKey.NO_MATCH);
    // a FLOAT declaration added after the data converts nothing: an integer is keyed by its float too, as the double of its value
    assertThat(EquiJoinKey.canonicalValue(123456789L, declared)).isEqualTo(EquiJoinKey.canonicalValue(1.23456792E8f, declared))
        .isEqualTo(EquiJoinKey.canonicalValue(123456789.0, declared));
    assertThat(EquiJoinKey.canonicalValue(new BigDecimal("0.1000000001"), declared)).isEqualTo(tenth);
    assertThat(EquiJoinKey.canonicalValue("#1:0", declared)).isSameAs(EquiJoinKey.UNHASHABLE);

    // without the declaration a text of a double below 2^24 still narrows, the text of an integer keeps its exact key
    final EquiJoinKey.FloatReading none = EquiJoinKey.FloatReading.NONE;
    assertThat(EquiJoinKey.canonicalValue("+123456789", none)).isEqualTo(123456789.0);
    assertThat(EquiJoinKey.canonicalValue("0.1000000001", none)).isEqualTo(tenth);
    assertThat(EquiJoinKey.canonicalValue("0.1", none)).isEqualTo(tenth);
    assertThat(EquiJoinKey.canonicalValue(" 42", none)).isEqualTo(42.0);
    assertThat(EquiJoinKey.canonicalValue("16777216", none)).isEqualTo(16777216.0);
    assertThat(EquiJoinKey.canonicalValue("30d", none)).isEqualTo(30.0);
    assertThat(EquiJoinKey.canonicalValue("TRUE", none)).isEqualTo(true);

    // no declaration: a phone number keeps its exact key, never unhashable
    assertThat(EquiJoinKey.canonicalValue("+14155552671", none)).isEqualTo(14155552671.0);
    assertThat(EquiJoinKey.canonicalValue(14155552671L, none)).isEqualTo(14155552671.0);
  }

  /**
   * Below 2^24 a double is keyed by the float it narrows to in every mode, the key of a FLOAT it equals, also one no type declares.
   * From 2^24 up, without a declaration, a double keeps its exact key, the one of the integer it equals, and a FLOAT of that range is
   * unhashable (#15778).
   */
  @Test
  void aDoubleIsKeyedByTheFloatItNarrowsTo() {
    for (final EquiJoinKey.FloatReading reading : EquiJoinKey.FloatReading.values()) {
      assertThat(EquiJoinKey.canonicalValue(0.1000000001, reading)).as("%s", reading).isEqualTo(EquiJoinKey.canonicalValue(0.1f, reading));
      assertThat(EquiJoinKey.canonicalValue(1.5, reading)).isEqualTo(1.5);
      assertThat(EquiJoinKey.canonicalValue(16777216.0, reading)).isEqualTo(16777216.0);
      assertThat(EquiJoinKey.canonicalValue(-0.0, reading)).isEqualTo(0.0);
      assertThat(EquiJoinKey.canonicalValue(1e300, reading)).isEqualTo(1e300);
      assertThat(EquiJoinKey.canonicalValue(Double.NaN, reading)).isSameAs(EquiJoinKey.NO_MATCH);
      assertThat(EquiJoinKey.canonicalValue("1.000000001e-1", reading)).isEqualTo((double) 0.1f);
    }
    final EquiJoinKey.FloatReading none = EquiJoinKey.FloatReading.NONE;
    assertThat(EquiJoinKey.canonicalValue(123456789.0, none)).isEqualTo(123456789.0).isEqualTo(EquiJoinKey.canonicalValue(123456789L, none));
    assertThat(EquiJoinKey.canonicalValue(1.700000000002E12, none)).isEqualTo(EquiJoinKey.canonicalValue(1_700_000_000_002L, none));
    assertThat(EquiJoinKey.canonicalValue("1700000000002.0", none)).isEqualTo(1.700000000002E12);
    assertThat(EquiJoinKey.canonicalValue(1.23456792E8f, none)).isSameAs(EquiJoinKey.UNHASHABLE);
    assertThat(EquiJoinKey.canonicalValue(16777216f, none)).isSameAs(EquiJoinKey.UNHASHABLE);
    assertThat(EquiJoinKey.canonicalValue(16777215f, none)).isEqualTo(16777215.0);
    assertThat(EquiJoinKey.canonicalValue(Float.POSITIVE_INFINITY, none)).isSameAs(EquiJoinKey.UNHASHABLE);
    assertThat(EquiJoinKey.canonicalValue(-1e-50, none)).isEqualTo(0.0).isEqualTo(EquiJoinKey.canonicalValue(-0.0f, none));
    // with the declaration a FLOAT of any range is keyed, and the numbers that narrow to it share its key
    final EquiJoinKey.FloatReading declared = EquiJoinKey.FloatReading.DECLARED;
    assertThat(EquiJoinKey.canonicalValue(1.23456792E8f, declared)).isEqualTo(EquiJoinKey.canonicalValue(123456789.0, declared));
    assertThat(EquiJoinKey.canonicalValue(Double.POSITIVE_INFINITY, declared)).isEqualTo(
        EquiJoinKey.canonicalValue(Float.POSITIVE_INFINITY, declared));
  }

  /** A double on the midpoint of two floats can come from a text or a decimal that rounds to either of them: it is unhashable. */
  @Test
  void aValueOnAFloatMidpointIsUnhashable() {
    // 1 + 2^-24 lies halfway between 1f and the next float
    final double midpoint = 1.0 + Math.ulp(1.0f) / 2.0;
    assertThat(EquiJoinKey.isFloatMidpoint(midpoint)).isTrue();
    assertThat(EquiJoinKey.isFloatMidpoint(1.0)).isFalse();
    assertThat(EquiJoinKey.isFloatMidpoint(0.1)).isFalse();
    assertThat(EquiJoinKey.isFloatMidpoint(Math.nextUp(midpoint))).isFalse();
    // a text a little above the midpoint, whose double is the midpoint: Float.parseFloat rounds it up, the double's narrowing to even
    final String text = new BigDecimal(midpoint).add(new BigDecimal("1e-30")).toPlainString();
    assertThat(Double.parseDouble(text)).isEqualTo(midpoint);
    assertThat(Float.parseFloat(text)).isNotEqualTo((float) Double.parseDouble(text));
    for (final EquiJoinKey.FloatReading reading : EquiJoinKey.FloatReading.values()) {
      assertThat(EquiJoinKey.canonicalValue(text, reading)).as("%s", reading).isSameAs(EquiJoinKey.UNHASHABLE);
      assertThat(EquiJoinKey.canonicalValue(new BigDecimal(text), reading)).as("%s", reading).isSameAs(EquiJoinKey.UNHASHABLE);
    }
  }
}
