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
 * Issue #13949: {@code ltrim/rtrim/btrim(s, '')} remove nothing, and {@code trim(BOTH|LEADING|TRAILING c FROM s)} refuses an empty {@code c}.
 * The expected answers were read from a live Neo4j 5.26.33.
 */
class CypherTrimEmptyTrimCharacterIssue13949Test extends TestHelper {
  @Test
  void anEmptyTrimStringRemovesNothing() {
    assertThat(value("RETURN ltrim('  x  ', '') AS v")).isEqualTo("  x  ");
    assertThat(value("RETURN rtrim('  x  ', '') AS v")).isEqualTo("  x  ");
    assertThat(value("RETURN btrim('  x  ', '') AS v")).isEqualTo("  x  ");
    assertThat(value("RETURN btrim($s, $c) AS v", Map.of("s", "\tx\n", "c", ""))).isEqualTo("\tx\n");
  }

  @Test
  void theTrimStringIsStillASetOfCharactersInTheFunctionForms() {
    assertThat(value("RETURN btrim('xyaxy', 'xy') AS v")).isEqualTo("a");
    assertThat(value("RETURN ltrim('xyaxy', 'xy') AS v")).isEqualTo("axy");
    assertThat(value("RETURN rtrim('xyaxy', 'xy') AS v")).isEqualTo("xya");
    assertThat(value("RETURN btrim('  x  ') AS v")).isEqualTo("x");
    assertThat(value("RETURN btrim('  x  ', null) AS v")).isNull();
  }

  @Test
  void theSqlStyleFormRefusesAnEmptyCharacter() {
    for (final String query : new String[] { "RETURN trim(BOTH '' FROM ' x ') AS v", "RETURN trim(LEADING '' FROM ' x ') AS v",
        "RETURN trim(TRAILING '' FROM ' x ') AS v" })
      assertThatThrownBy(() -> value(query)).as(query).hasMessageContaining("must be of length 1");
    assertThat(value("RETURN trim(BOTH 'x' FROM 'xxaxx') AS v")).isEqualTo("a");
    assertThat(value("RETURN trim(LEADING 'x' FROM 'xxaxx') AS v")).isEqualTo("axx");
    assertThat(value("RETURN trim(TRAILING 'x' FROM 'xxaxx') AS v")).isEqualTo("xxa");
    // one code point, two UTF-16 units
    assertThat(value("RETURN trim(BOTH '\uD83D\uDE00' FROM '\uD83D\uDE00a\uD83D\uDE00') AS v")).isEqualTo("a");
    assertThat(value("RETURN trim(BOTH FROM '  x  ') AS v")).isEqualTo("x");
    assertThat(value("RETURN trim(BOTH null FROM 'x') AS v")).isNull();
  }

  private Object value(final String query) {
    return value(query, Map.of());
  }

  private Object value(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      return rs.next().getProperty("v");
    }
  }
}
