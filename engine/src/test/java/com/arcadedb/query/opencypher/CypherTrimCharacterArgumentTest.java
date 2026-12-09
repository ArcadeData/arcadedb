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
 * Issue #14491: the trim character of {@code trim(BOTH|LEADING|TRAILING c FROM s)} is ONE character, a code point, while the
 * characters of {@code ltrim / rtrim / btrim(s, chars)} are a set. A {@code c} of more than one code point used to be taken as a
 * set too; Neo4j 5.26 refuses it, as it refuses an empty one (the empty case and the absent character are covered by
 * {@link CypherTrimEmptyCharacterSetIssue13949Test}).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherTrimCharacterArgumentTest extends TestHelper {
  private static final String MESSAGE = "The argument `trimCharacterString` in the `trim()` function must be of length 1";

  @Test
  void aSetOfSeveralCharactersStripsEachOfThem() {
    assertThat(single("RETURN ltrim('abx', 'ab') AS v")).isEqualTo("x");
    assertThat(single("RETURN rtrim('xab', 'ab') AS v")).isEqualTo("x");
    assertThat(single("RETURN btrim('abxba', 'ab') AS v")).isEqualTo("x");
  }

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
}
