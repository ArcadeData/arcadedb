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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The trim character of {@code trim(BOTH c FROM s)} is one character, and the characters of {@code ltrim / rtrim / btrim(s, chars)} are
 * a set, which can be empty and then strips nothing. Every value below was answered by Neo4j 5.26.33. An absent trim character
 * ({@code trim(BOTH FROM s)}) strips whitespace.
 */
class CypherTrimCharacterArgumentTest extends TestHelper {
  @Test
  void anEmptySetOfCharactersStripsNothing() {
    assertThat(single("RETURN ltrim(' x ', '') AS v")).isEqualTo(" x ");
    assertThat(single("RETURN rtrim(' x ', '') AS v")).isEqualTo(" x ");
    assertThat(single("RETURN btrim(' x ', '') AS v")).isEqualTo(" x ");
    assertThat(single("RETURN btrim('  ', '') AS v")).isEqualTo("  ");
    assertThat(single("RETURN btrim('', '') AS v")).isEqualTo("");
  }

  @Test
  void aSetOfSeveralCharactersStripsEachOfThem() {
    assertThat(single("RETURN ltrim('abx', 'ab') AS v")).isEqualTo("x");
    assertThat(single("RETURN rtrim('xab', 'ab') AS v")).isEqualTo("x");
    assertThat(single("RETURN btrim('abxba', 'ab') AS v")).isEqualTo("x");
  }

  @Test
  void theCharacterOfTheSqlFormIsOneCodePoint() {
    assertThat(single("RETURN trim(BOTH 'x' FROM 'xxaxx') AS v")).isEqualTo("a");
    assertThat(single("RETURN trim(LEADING 'x' FROM 'xxaxx') AS v")).isEqualTo("axx");
    assertThat(single("RETURN trim(TRAILING 'x' FROM 'xxaxx') AS v")).isEqualTo("xxa");
    assertThat(single("RETURN trim(BOTH '\u00e9' FROM '\u00e9x\u00e9') AS v")).isEqualTo("x");
    assertThat(single("RETURN trim(BOTH '\ud83d\ude00' FROM '\ud83d\ude00x\ud83d\ude00') AS v")).isEqualTo("x");
    assertThat(single("RETURN trim(BOTH ' ' FROM '  x  ') AS v")).isEqualTo("x");
  }

  @Test
  void aCharacterThatIsEmptyOrLongerThanOneIsRefused() {
    for (final String character : new String[] { "", "ab", "e\u0301" })
      for (final String mode : new String[] { "BOTH", "LEADING", "TRAILING" })
        assertThatThrownBy(() -> single("RETURN trim(" + mode + " $c FROM $s) AS v", Map.of("c", character, "s", " x ")))
            .as("%s '%s'", mode, character).hasMessageContaining("must be of length 1");
  }

  @Test
  void anAbsentCharacterStripsWhitespaceAndANullOneAnswersNull() {
    assertThat(single("RETURN trim(BOTH FROM '  x  ') AS v")).isEqualTo("x");
    assertThat(single("RETURN trim(LEADING FROM '  x  ') AS v")).isEqualTo("x  ");
    assertThat(single("RETURN trim(TRAILING FROM '  x  ') AS v")).isEqualTo("  x");
    assertThat(single("RETURN trim('  x  ') AS v")).isEqualTo("x");
    assertThat(single("RETURN trim(BOTH null FROM ' x ') AS v")).isNull();
    assertThat(single("RETURN trim(BOTH 'a' FROM null) AS v")).isNull();
    assertThat(single("RETURN btrim(' x ', null) AS v")).isNull();
  }

  private Object single(final String query) {
    return single(query, Map.of());
  }

  private Object single(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.command("opencypher", query, parameters)) {
      return rs.next().getProperty("v");
    }
  }
}
