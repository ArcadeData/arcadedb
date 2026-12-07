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

/**
 * Issue #13949: {@code ltrim(s, c)}, {@code rtrim(s, c)} and {@code btrim(s, c)} remove the characters of the set {@code c}. An empty
 * set removes nothing, so {@code s} comes back unchanged, as Neo4j answers; it used to strip the whitespace instead, as the
 * one-argument forms do.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherTrimEmptyCharacterSetIssue13949Test extends TestHelper {
  @Test
  void anEmptySetRemovesNothing() {
    assertThat(value("RETURN ltrim('  x  ', '') AS x")).isEqualTo("  x  ");
    assertThat(value("RETURN rtrim('  x  ', '') AS x")).isEqualTo("  x  ");
    assertThat(value("RETURN btrim('  x  ', '') AS x")).isEqualTo("  x  ");
    assertThat(value("RETURN btrim('\tx\n', '') AS x")).isEqualTo("\tx\n");
  }

  @Test
  void anEmptySetFromAParameterRemovesNothing() {
    final Map<String, Object> params = Map.of("s", "  x  ", "c", "");
    assertThat(value("RETURN ltrim($s, $c) AS x", params)).isEqualTo("  x  ");
    assertThat(value("RETURN rtrim($s, $c) AS x", params)).isEqualTo("  x  ");
    assertThat(value("RETURN btrim($s, $c) AS x", params)).isEqualTo("  x  ");
  }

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

  @Test
  void aStoredValueKeepsItsWhitespace() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {s: '  x  ', c: ''})"));
    assertThat(value("MATCH (n:N) RETURN btrim(n.s, n.c) AS x")).isEqualTo("  x  ");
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
