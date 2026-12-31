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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The character argument of the trim functions: {@code ltrim / rtrim / btrim(s, chars)} take a set, while the trim character of
 * {@code trim(BOTH|LEADING|TRAILING c FROM s)} is ONE character, a code point.
 * <p>
 * Issue #14491: a {@code c} of more than one code point used to be taken as a set too; Neo4j 5.26 refuses it, as it refuses an
 * empty one.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherTrimCharacterArgumentTest extends TestHelper {
  private static final String MESSAGE = "The argument `trimCharacterString` in the `trim()` function must be of length 1";

  // Regression: #14491
  @Test
  void aSetOfSeveralCharactersStripsEachOfThem() {
    assertThat(single("RETURN ltrim('abx', 'ab') AS v")).isEqualTo("x");
    assertThat(single("RETURN rtrim('xab', 'ab') AS v")).isEqualTo("x");
    assertThat(single("RETURN btrim('abxba', 'ab') AS v")).isEqualTo("x");
  }

  // Regression: #14491
  @Test
  void theCharacterOfTheSqlFormIsOneCodePoint() {
    assertThat(single("RETURN trim(LEADING 'x' FROM 'xxaxx') AS v")).isEqualTo("axx");
    assertThat(single("RETURN trim(TRAILING 'x' FROM 'xxaxx') AS v")).isEqualTo("xxa");
    // a precomposed letter and a character outside the basic plane (two chars in Java) are one code point each
    assertThat(single("RETURN trim(BOTH '\u00e9' FROM '\u00e9x\u00e9') AS v")).isEqualTo("x");
    assertThat(single("RETURN trim(BOTH '\ud83d\ude00' FROM '\ud83d\ude00x\ud83d\ude00') AS v")).isEqualTo("x");
    assertThat(single("RETURN trim(LEADING $c FROM $s) AS v", Map.of("c", "\ud83d\ude00", "s", "\ud83d\ude00x"))).isEqualTo("x");
    assertThat(single("RETURN trim(BOTH ' ' FROM '  x  ') AS v")).isEqualTo("x");
  }

  // Regression: #14491
  @Test
  void aCharacterThatIsEmptyOrLongerThanOneIsRefused() {
    // "ab" is two characters, "e" + U+0301 (combining acute accent) is two code points and so is the emoji followed by "x"
    for (final String character : new String[] { "", "ab", "e\u0301", "\ud83d\ude00x" })
      for (final String mode : new String[] { "BOTH", "LEADING", "TRAILING" })
        assertThatThrownBy(() -> single("RETURN trim(" + mode + " $c FROM $s) AS v", Map.of("c", character, "s", "abxba")))
            .as("%s '%s'", mode, character)
            .isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining(MESSAGE);
  }

  // Regression: #14491
  @Test
  void aLiteralCharacterLongerThanOneIsRefused() {
    assertThatThrownBy(() -> single("RETURN trim(BOTH 'ab' FROM 'abxba') AS v")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining(MESSAGE);
    // the function-call spelling of the same form, as written by hand
    assertThatThrownBy(() -> single("RETURN trim('BOTH', 'ab', 'abxba') AS v")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining(MESSAGE);
  }

  private Object single(final String query) {
    return single(query, Map.of());
  }

  private Object single(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      return rs.next().getProperty("v");
    }
  }

  /*
   * Issue #13949: an empty set of ltrim/rtrim/btrim(s, c) removes nothing, as Neo4j answers; it used to strip the whitespace, as the
   * one-argument forms do. In the SQL-style form trim(mode c FROM s) a written empty c is the argument error Neo4j raises; it used to
   * strip the whitespace, because the parser also passed '' for "no trim character written".
   */
  // Regression: #13949
  @Test
  void anEmptySetRemovesNothing() {
    assertThat(value("RETURN ltrim('  x  ', '') AS x")).isEqualTo("  x  ");
    assertThat(value("RETURN rtrim('  x  ', '') AS x")).isEqualTo("  x  ");
    assertThat(value("RETURN btrim('  x  ', '') AS x")).isEqualTo("  x  ");
    assertThat(value("RETURN btrim('\tx\n', '') AS x")).isEqualTo("\tx\n");
  }

  // Regression: #13949
  @Test
  void anEmptySetFromAParameterRemovesNothing() {
    final Map<String, Object> params = Map.of("s", "  x  ", "c", "");
    assertThat(value("RETURN ltrim($s, $c) AS x", params)).isEqualTo("  x  ");
    assertThat(value("RETURN rtrim($s, $c) AS x", params)).isEqualTo("  x  ");
    assertThat(value("RETURN btrim($s, $c) AS x", params)).isEqualTo("  x  ");
  }

  // Regression: #13949
  @Test
  void theOtherFormsAnswerAsBefore() {
    assertThat(value("RETURN ltrim('  x  ') AS x")).isEqualTo("x  ");
    assertThat(value("RETURN rtrim('  x  ') AS x")).isEqualTo("  x");
    assertThat(value("RETURN btrim('  x  ') AS x")).isEqualTo("x");
    assertThat(value("RETURN trim('  x  ') AS x")).isEqualTo("x");
    assertThat(value("RETURN ltrim('xxaxx', 'x') AS x")).isEqualTo("axx");
    assertThat(value("RETURN rtrim('xxaxx', 'x') AS x")).isEqualTo("xxa");
    assertThat(value("RETURN btrim('xxaxx', 'x') AS x")).isEqualTo("a");
    assertThat(value("RETURN ltrim('', '') AS x")).isEqualTo("");
    assertThat(value("RETURN btrim(null, '') AS x")).isNull();
    assertThat(value("RETURN btrim('  x  ', null) AS x")).isNull();
    // the SQL-style form without a trim character strips the whitespace
    assertThat(value("RETURN trim(LEADING FROM '  x  ') AS x")).isEqualTo("x  ");
    assertThat(value("RETURN trim(TRAILING FROM '  x  ') AS x")).isEqualTo("  x");
    assertThat(value("RETURN trim(BOTH FROM '  x  ') AS x")).isEqualTo("x");
    assertThat(value("RETURN trim(BOTH 'x' FROM 'xxaxx') AS x")).isEqualTo("a");
  }

  // Regression: #13949
  @Test
  void theSqlStyleFormRefusesAWrittenEmptyTrimCharacter() {
    // Neo4j raises an argument error: '' is not a trim character, and the form strips the whitespace only when none is written
    assertEmptyTrimCharacterRefused("RETURN trim(BOTH '' FROM ' x ') AS x", Map.of());
    assertEmptyTrimCharacterRefused("RETURN trim(LEADING '' FROM ' x ') AS x", Map.of());
    assertEmptyTrimCharacterRefused("RETURN trim(TRAILING '' FROM ' x ') AS x", Map.of());
    assertEmptyTrimCharacterRefused("RETURN trim(BOTH $c FROM ' x ') AS x", Map.of("c", ""));
    // the function-call spelling of the same form, as written by hand
    assertEmptyTrimCharacterRefused("RETURN trim('BOTH', '', ' x ') AS x", Map.of());
  }

  // Regression: #13949
  @Test
  void theSqlStyleFormWithoutATrimCharacterStillStripsTheWhitespace() {
    assertThat(value("RETURN trim(LEADING FROM '\t x \n') AS x")).isEqualTo("x \n");
    assertThat(value("RETURN trim(TRAILING FROM '\t x \n') AS x")).isEqualTo("\t x");
    assertThat(value("RETURN trim(BOTH FROM '\t x \n') AS x")).isEqualTo("x");
    assertThat(value("RETURN trim(FROM '  x  ') AS x")).isEqualTo("x");
    assertThat(value("RETURN trim(BOTH FROM null) AS x")).isNull();
    assertThat(value("RETURN trim(BOTH null FROM ' x ') AS x")).isNull();
    assertThat(value("RETURN trim(BOTH $c FROM 'xxaxx') AS x", Map.of("c", "x"))).isEqualTo("a");
  }

  // Regression: #13949
  @Test
  void aStoredValueKeepsItsWhitespace() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {s: '  x  ', c: ''})"));
    assertThat(value("MATCH (n:N) RETURN btrim(n.s, n.c) AS x")).isEqualTo("  x  ");
  }

  private void assertEmptyTrimCharacterRefused(final String query, final Map<String, Object> params) {
    assertThatThrownBy(() -> value(query, params))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("trimCharacterString");
  }

  private Object value(final String query) {
    return value(query, Map.of());
  }

  private Object value(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      assertThat(rs.hasNext()).isTrue();
      final Object value = rs.next().getProperty("x");
      assertThat(rs.hasNext()).isFalse();
      return value;
    }
  }
}
