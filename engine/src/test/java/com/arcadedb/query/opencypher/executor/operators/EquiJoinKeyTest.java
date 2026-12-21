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
   * A key with a FLOAT-declared side keys a text and a double by the float they round to, the key of the FLOAT they equal; a key
   * that may meet one leaves unhashable only the texts whose float reading differs from their double reading (#15778).
   */
  @Test
  void aTextIsKeyedByItsFloatReadingWhereAFloatDeclarationReadsIt() {
    final EquiJoinKey.FloatReading declared = EquiJoinKey.FloatReading.DECLARED;
    final Object tenth = EquiJoinKey.canonicalValue(0.1f, declared);
    assertThat(tenth).isEqualTo(0.1);
    for (final Object value : List.of("0.1000000001", " 0.1000000001", "+0.1000000001", "1.000000001e-1", "0.1000000001f", "0.1",
        0.1000000001, 0.1))
      assertThat(EquiJoinKey.canonicalValue(value, declared)).as("'%s'", value).isEqualTo(tenth);
    assertThat(EquiJoinKey.canonicalValue("+123456789", declared)).isEqualTo(EquiJoinKey.canonicalValue(1.23456792E8f, declared));
    assertThat(EquiJoinKey.canonicalValue("-0.0", declared)).isEqualTo(0.0);
    assertThat(EquiJoinKey.canonicalValue("x", declared)).isEqualTo("x");
    assertThat(EquiJoinKey.canonicalValue("NaN", declared)).isEqualTo("NaN");
    assertThat(EquiJoinKey.canonicalValue(Double.NaN, declared)).isSameAs(EquiJoinKey.NO_MATCH);
    assertThat(EquiJoinKey.canonicalValue(123456789L, declared)).isEqualTo(123456789.0);
    assertThat(EquiJoinKey.canonicalValue("#1:0", declared)).isSameAs(EquiJoinKey.UNHASHABLE);

    final EquiJoinKey.FloatReading possible = EquiJoinKey.FloatReading.POSSIBLE;
    for (final String text : List.of("0.1000000001", "+123456789", "123456789", "+14155552671", "1e39"))
      assertThat(EquiJoinKey.canonicalValue(text, possible)).as("'%s'", text).isSameAs(EquiJoinKey.UNHASHABLE);
    assertThat(EquiJoinKey.canonicalValue("0.1", possible)).isEqualTo(0.1);
    assertThat(EquiJoinKey.canonicalValue(" 42", possible)).isEqualTo(42.0);
    assertThat(EquiJoinKey.canonicalValue("30d", possible)).isEqualTo(30.0);
    assertThat(EquiJoinKey.canonicalValue("TRUE", possible)).isEqualTo(true);
    assertThat(EquiJoinKey.canonicalValue(0.1000000001, possible)).isEqualTo(0.1000000001);

    // no declaration: a phone number keeps its double key, never unhashable
    assertThat(EquiJoinKey.canonicalValue("+14155552671", EquiJoinKey.FloatReading.NONE)).isEqualTo(14155552671.0);
  }
}
