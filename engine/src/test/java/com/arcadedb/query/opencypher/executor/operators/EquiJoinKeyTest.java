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

  /** A text a declaration reads as a number or a boolean out of that shape cannot be hashed: the comparison decides. */
  @Test
  void aTextADeclarationReadsOutOfCanonicalShapeIsNotHashed() {
    for (final String text : List.of("+1", " 2", " 1.5", "+1.5", "1.5e0", ".15e1", "1.", "TRUE", "False", " true", "NaN", "-Infinity "))
      assertThat(EquiJoinKey.canonicalValue(text)).as(text).isSameAs(EquiJoinKey.UNHASHABLE);
  }
}
