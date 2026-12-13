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
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14084: the text of {@code toInteger()} (and of {@code toIntegerOrNull()}, of
 * {@code toIntegerList()} and of {@code toFloat()}) is read the way the reference implementation reads it.
 * <p>
 * The expected values follow Neo4j 2025.10.1 (Cypher 5.25), not the 5.26 LTS, which parses a text as it is written:
 * <ul>
 *   <li>{@code toInteger(' 12 ')} is {@code 12}: the surrounding whitespace is not part of the number</li>
 *   <li>{@code toInteger('0x10')} is {@code 16} and {@code toFloat('0x10')} is {@code 16.0}: the hexadecimal
 *   form is read too</li>
 *   <li>{@code toInteger('not a number')} is still {@code null}</li>
 * </ul>
 */
class CypherToIntegerTrimsTextIssue14084Test extends TestHelper {

  @Test
  void anIntegerTextIsTrimmed() {
    assertThat(single("RETURN toInteger(' 12 ') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger('12 ') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger(' 12') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger('\\t12\\n') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger('  1e3  ') AS r")).isEqualTo(1000L);
    assertThat(single("RETURN toInteger(' 12.5 ') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger(' -12 ') AS r")).isEqualTo(-12L);
  }

  @Test
  void theOrNullAndListFormsTrimTheTextToo() {
    assertThat(single("RETURN toIntegerOrNull(' 12 ') AS r")).isEqualTo(12L);
    assertThat(list("RETURN toIntegerList([' 12 ']) AS r")).containsExactly(12L);
    assertThat(list("RETURN toIntegerList([' 12 ', 'not a number']) AS r")).containsExactly(12L, null);
  }

  @Test
  void theHexadecimalFormIsRead() {
    assertThat(single("RETURN toInteger('0x10') AS r")).isEqualTo(16L);
    assertThat(single("RETURN toInteger(' 0x10 ') AS r")).isEqualTo(16L);
    assertThat(single("RETURN toInteger('-0x10') AS r")).isEqualTo(-16L);
    assertThat(single("RETURN toInteger('0x7fffffffffffffff') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toFloat('0x10') AS r")).isEqualTo(16.0d);
    assertThat(single("RETURN toFloat(' 0x10 ') AS r")).isEqualTo(16.0d);
  }

  @Test
  void aHexadecimalTextThatIsNotOneIsNotANumber() {
    assertThat(single("RETURN toInteger('0x') AS r")).isNull();
    assertThat(single("RETURN toInteger('0X10') AS r")).isNull();
    assertThat(single("RETURN toInteger('0xzz') AS r")).isNull();
    assertThat(single("RETURN toInteger('#10') AS r")).isNull();
    // a value that does not fit a long is not a number
    assertThat(single("RETURN toInteger('0x8000000000000000') AS r")).isNull();
  }

  @Test
  void aTextThatIsNotANumberIsStillNull() {
    assertThat(single("RETURN toInteger('not a number') AS r")).isNull();
    assertThat(single("RETURN toInteger('12abc') AS r")).isNull();
    assertThat(single("RETURN toInteger('') AS r")).isNull();
    assertThat(single("RETURN toInteger('4 2') AS r")).isNull();
    assertThat(single("RETURN toInteger(' ') AS r")).isNull();
  }

  /** The padded and the unpadded form of one out of range text differ, as they do on Neo4j 2025.10.1. */
  @Test
  void aPaddedFloatTextOutOfRangeSaturates() {
    assertThat(single("RETURN toInteger(' 1e19 ') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toInteger('1e19 ') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toInteger(' -1e19 ') AS r")).isEqualTo(Long.MIN_VALUE);
    assertThat(single("RETURN toInteger(' 9223372036854775807.9 ') AS r")).isEqualTo(Long.MAX_VALUE);
    // a decimal point or an exponent makes a float, however the digits and the exponent add up
    assertThat(single("RETURN toInteger(' 12345678901234567890.0 ') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toInteger(' 12345678901234567890e0 ') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toInteger(' 9.223372036854775808E18 ') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toInteger(' -9.223372036854775809e18 ') AS r")).isEqualTo(Long.MIN_VALUE);
  }

  @Test
  void aPaddedIntegerTextOutOfRangeIsNotANumber() {
    assertThat(single("RETURN toInteger(' 9223372036854775808 ') AS r")).isNull();
    assertThat(single("RETURN toInteger(' -9223372036854775809 ') AS r")).isNull();
    assertThat(single("RETURN toInteger(' 12345678901234567890 ') AS r")).isNull();
    assertThat(single("RETURN toInteger(' -12345678901234567890 ') AS r")).isNull();
    assertThat(single("RETURN toInteger(' 12345678901234567890. ') AS r")).isNull();
    assertThat(single("RETURN toInteger(' -9223372036854775808 ') AS r")).isEqualTo(Long.MIN_VALUE);
  }

  @Test
  void anUnpaddedTextOutOfRangeIsStillAnError() {
    for (final String text : List.of("1e19", "-1e19", "12345678901234567890", "12345678901234567890e0"))
      assertThatThrownBy(() -> single("RETURN toInteger('" + text + "') AS r")).hasMessageContaining("is too large");
  }

  @Test
  void theOrNullAndListFormsReadATextOutOfRangeAsToIntegerDoes() {
    assertThat(single("RETURN toIntegerOrNull(' 1e19 ') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toIntegerOrNull(' 12345678901234567890 ') AS r")).isNull();
    assertThat(single("RETURN toIntegerOrNull('12345678901234567890') AS r")).isNull();
    assertThat(single("RETURN toIntegerOrNull('1e19') AS r")).isNull();
    assertThat(list("RETURN toIntegerList([' 1e19 ', ' -1e19 ', ' 12345678901234567890 ', '12345678901234567890', '1e19']) AS r"))
        .containsExactly(Long.MAX_VALUE, Long.MIN_VALUE, null, null, null);
  }

  @Test
  void theHexadecimalFormCoversTheWholeLongRange() {
    assertThat(single("RETURN toInteger('-0x8000000000000000') AS r")).isEqualTo(Long.MIN_VALUE);
    assertThat(single("RETURN toFloat('-0x8000000000000000') AS r")).isEqualTo((double) Long.MIN_VALUE);
    assertThat(single("RETURN toInteger('-0x8000000000000001') AS r")).isNull();
    assertThat(single("RETURN toInteger('0xffffffffffffffff') AS r")).isNull();
    assertThat(single("RETURN toInteger('0x10000000000000000') AS r")).isNull();
    assertThat(single("RETURN toInteger('0x0000000000000000000010') AS r")).isEqualTo(16L);
    assertThat(single("RETURN toInteger('0xaBcDeF') AS r")).isEqualTo(0xABCDEFL);
    // fullwidth digits, which Neo4j 2025.10.1 reads too
    assertThat(single("toInteger", "0x\uFF11\uFF10")).isEqualTo(16L);
  }

  @Test
  void aSignedHexadecimalTextTakesOnlyALeadingMinus() {
    for (final String text : List.of("+0x10", " +0x10 ", "0x+10", "0x-10", "-0x-10", "--0x10", "-0x")) {
      assertThat(single("toInteger", text)).as(text).isNull();
      assertThat(single("toFloat", text)).as(text).isNull();
    }
  }

  @Test
  void toFloatReadsTheHexadecimalFormAndKeepsItsOtherForms() {
    assertThat(single("RETURN toFloat('-0x10') AS r")).isEqualTo(-16.0d);
    assertThat(single("RETURN toFloat('0X10') AS r")).isNull();
    assertThat(single("RETURN toFloat('0x') AS r")).isNull();
    assertThat(single("RETURN toFloat('0x8000000000000000') AS r")).isNull();
    assertThat(single("RETURN toFloatOrNull(' 0x10 ') AS r")).isEqualTo(16.0d);
    assertThat(list("RETURN toFloatList(['0x10', '0X10']) AS r")).containsExactly(16.0d, null);
    // the forms Double.parseDouble() reads, which Neo4j reads as well
    assertThat(single("RETURN toFloat('0x1p3') AS r")).isEqualTo(8.0d);
    assertThat(single("RETURN toFloat(' 1d ') AS r")).isEqualTo(1.0d);
    assertThat((Double) single("RETURN toFloat(' NaN ') AS r")).isNaN();
  }

  /**
   * Only the characters {@link String#trim()} strips are surrounding whitespace. Neo4j 5.26 answers {@code null} for these
   * texts too, while 2025.10.1 answers 12: a known difference from the latter.
   */
  @Test
  void aNonAsciiSpaceIsNotTrimmed() {
    assertThat(single("toInteger", "\u00A012")).isNull();
    assertThat(single("toInteger", "\u300012")).isNull();
    assertThat(single("toFloat", "\u300012")).isNull();
  }

  private Object single(final String function, final String text) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + function + "($text) AS r", Map.of("text", text))) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }

  @SuppressWarnings("unchecked")
  private List<Object> list(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return (List<Object>) rs.next().getProperty("r");
    }
  }
}
