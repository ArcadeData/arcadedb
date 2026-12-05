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
package com.arcadedb.index.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A wildcard clause reads its pattern by code point, as Lucene's WildcardQuery does: a literal character above U+FFFF is matched
 * whole, and {@code ?} and {@code *} also match a line terminator (issue #14672).
 */
class Issue14672FullTextWildcardCodePointTest extends TestHelper {

  /** The word "pular" in Adlam script: five letters, each one above U+FFFF. */
  private static final String P = Character.toString(0x1E928);
  private static final String U = Character.toString(0x1E935);
  private static final String L = Character.toString(0x1E924);
  private static final String A = Character.toString(0x1E922);
  private static final String R = Character.toString(0x1E92A);

  @Test
  void aWildcardWithALiteralAboveTheBasicPlaneMatches() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.text STRING");
      database.command("sql", "CREATE INDEX ON Doc (text) FULL_TEXT");
      database.command("sql", "INSERT INTO Doc SET id = 1, text = ?", "word " + P + U + L + A + R);
      database.command("sql", "INSERT INTO Doc SET id = 2, text = 'word pular'");
    });

    // the term, prefix and fuzzy clauses already matched: the wildcard clause now gives the same answer
    assertThat(ids("Doc", P + U + L + A + R)).containsExactly(1);
    assertThat(ids("Doc", P + U + L + A + "*")).containsExactly(1);
    assertThat(ids("Doc", P + U + "?" + A + R)).containsExactly(1);
    assertThat(ids("Doc", P + U + "*" + A + R)).containsExactly(1);
    assertThat(ids("Doc", P + U + L + A + "?")).containsExactly(1);
    // an escaped literal above U+FFFF is still one character
    assertThat(ids("Doc", P + U + "\\" + L + A + "?")).containsExactly(1);
    // one ? stands for one character, not for one half of it
    assertThat(ids("Doc", P + U + "??" + A + R)).isEmpty();
    assertThat(ids("Doc", "pu?ar")).containsExactly(2);
  }

  @Test
  void aWildcardMatchesALineTerminator() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE K");
      database.command("sql", "CREATE PROPERTY K.text STRING");
      database.command("sql",
          "CREATE INDEX ON K (text) FULL_TEXT METADATA {\"analyzer\": \"org.apache.lucene.analysis.core.KeywordAnalyzer\"}");
      database.command("sql", "INSERT INTO K SET id = 1, text = ?", "line1\nline2");
      database.command("sql", "INSERT INTO K SET id = 2, text = 'line1 line2'");
      database.command("sql", "INSERT INTO K SET id = 3, text = ?", "line1\r\nline2");
    });

    assertThat(ids("K", "line1?line2")).containsExactly(1, 2);
    assertThat(ids("K", "line1*line2")).containsExactly(1, 2, 3);
    assertThat(ids("K", "line1??line2")).containsExactly(3);
  }

  private List<Integer> ids(final String type, final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT id FROM " + type + " WHERE SEARCH_INDEX('" + type + "[text]', :q) = true ORDER BY id", Map.of("q", query))) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }
}
