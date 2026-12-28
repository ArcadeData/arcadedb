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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The size of the text of a full-text lookup: {@code CONTAINSTEXT} takes 10,000 words or tokens, the Lucene syntax of
 * {@code SEARCH_INDEX} and the trigrams of a TEXT index have their own limits.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class FullTextLookupTextSizeTest extends TestHelper {
  private static final int      MAX    = 10_000;
  private static final String[] TYPES  = { "SingleBM25", "SingleCLASSIC", "MultiBM25", "MultiCLASSIC" };
  private static final String   REASON = "more than " + MAX + " words or tokens";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      for (final String similarity : new String[] { "BM25", "CLASSIC" }) {
        final String metadata = " FULL_TEXT METADATA {\"similarity\": \"" + similarity + "\"}";

        database.command("sql", "CREATE DOCUMENT TYPE Single" + similarity);
        database.command("sql", "CREATE PROPERTY Single" + similarity + ".body STRING");
        database.command("sql", "CREATE INDEX ON Single" + similarity + " (body)" + metadata);
        database.command("sql", "INSERT INTO Single" + similarity + " SET id = 'a', body = 'hello 中'");

        database.command("sql", "CREATE DOCUMENT TYPE Multi" + similarity);
        database.command("sql", "CREATE PROPERTY Multi" + similarity + ".title STRING");
        database.command("sql", "CREATE PROPERTY Multi" + similarity + ".body STRING");
        database.command("sql", "CREATE INDEX ON Multi" + similarity + " (title, body)" + metadata);
        database.command("sql", "INSERT INTO Multi" + similarity + " SET id = 'a', title = 'hello', body = 'hello 中'");
      }
    });
  }

  @Test
  void wordsUpToTheLimitAreLookedUp() {
    assertLimit(" " + "hello ".repeat(MAX), " " + "hello ".repeat(MAX + 1));
  }

  @Test
  void tokensOfOneWordUpToTheLimitAreLookedUp() {
    assertLimit("hello-".repeat(MAX), "hello-".repeat(MAX + 1));
    assertLimit("中".repeat(MAX), "中".repeat(MAX + 1));
  }

  @Test
  void tokensOfAllWordsCountTogether() {
    assertLimit("hello-hello ".repeat(MAX / 2), "hello-hello ".repeat(MAX / 2) + "hello");
  }

  @Test
  void conditionsOfOneLookupShareTheLimit() {
    final String half = "hello ".repeat(MAX / 2);
    database.transaction(() -> {
      for (final String type : new String[] { "MultiBM25", "MultiCLASSIC" }) {
        final String query = "SELECT id FROM " + type + " WHERE title CONTAINSTEXT :title AND body CONTAINSTEXT :body";
        assertThat(ids(query, Map.of("title", half, "body", half))).as(type).containsExactly("a");
        assertThatThrownBy(() -> ids(query, Map.of("title", half, "body", half + "hello"))).as(type)
            .isInstanceOf(FullTextQueryParseException.class).hasMessageContaining(REASON);
      }
    });
  }

  @Test
  void everyConditionCountsWhenAnEarlierOneMatchesNothing() {
    database.transaction(() -> {
      for (final String type : new String[] { "MultiBM25", "MultiCLASSIC" }) {
        final String query = "SELECT id FROM " + type + " WHERE title CONTAINSTEXT 'absent' AND body CONTAINSTEXT :body";
        assertThat(ids(query, Map.of("body", "hello"))).as(type).isEmpty();
        assertThatThrownBy(() -> ids(query, Map.of("body", "hello ".repeat(MAX + 1)))).as(type)
            .isInstanceOf(FullTextQueryParseException.class).hasMessageContaining(REASON);
      }
    });
  }

  @Test
  void wordsOfAPropertyValueCountWhateverItsAnalyzerMakesOfThem() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Whole");
      database.command("sql", "CREATE PROPERTY Whole.title STRING");
      database.command("sql", "CREATE PROPERTY Whole.body STRING");
      database.command("sql", "CREATE INDEX ON Whole (title, body) FULL_TEXT METADATA "
          + "{\"title_analyzer\": \"org.apache.lucene.analysis.core.KeywordAnalyzer\"}");

      final String query = "SELECT FROM Whole WHERE title CONTAINSTEXT :text";
      assertThat(ids(query, Map.of("text", "\t" + "hello \n".repeat(MAX)))).isEmpty();
      assertThatThrownBy(() -> ids(query, Map.of("text", "hello ".repeat(MAX + 1))))
          .isInstanceOf(FullTextQueryParseException.class).hasMessageContaining(REASON);
    });
  }

  @Test
  void searchIndexAcceptsALongPhraseAndRefusesAnOversizedText() {
    database.transaction(() -> {
      final String query = "SELECT id FROM SingleBM25 WHERE SEARCH_INDEX('SingleBM25[body]', :text) = true";

      assertThat(ids(query, Map.of("text", "\"" + "hello ".repeat(MAX * 2) + "\""))).isEmpty();
      assertThat(ids(query, Map.of("text", "hello ".repeat(1_000)))).containsExactly("a");

      assertThatThrownBy(() -> ids(query, Map.of("text", "hello ".repeat(163_841))))
          .hasStackTraceContaining("more than 163840 words and operators");
      assertThatThrownBy(() -> ids(query, Map.of("text", "\"" + "hello ".repeat(163_841) + "\"")))
          .hasStackTraceContaining("more than 163840 analyzed tokens");
    });
  }

  @Test
  void trigramsOfALongPatternAreCapped() {
    final StringBuilder text = new StringBuilder();
    for (int i = 0; i < MAX * 2; i++)
      text.append((char) ('一' + i));

    assertThat(TextTrigramAnalyzer.distinctTrigrams(text.toString())).hasSize(MAX);
    assertThat(TextTrigramAnalyzer.distinctTrigrams(text.substring(0, 100))).hasSize(98);
  }

  private void assertLimit(final String accepted, final String refused) {
    database.transaction(() -> {
      for (final String type : TYPES) {
        final String query = "SELECT id FROM " + type + " WHERE body CONTAINSTEXT :text";
        assertThat(ids(query, Map.of("text", accepted))).as(type).containsExactly("a");
        assertThatThrownBy(() -> ids(query, Map.of("text", refused))).as(type)
            .isInstanceOf(FullTextQueryParseException.class).hasMessageContaining(REASON);
      }
    });
  }

  private List<String> ids(final String query, final Map<String, Object> parameters) {
    final List<String> ids = new ArrayList<>();
    try (final ResultSet result = database.query("sql", query, parameters)) {
      while (result.hasNext())
        ids.add(result.next().getProperty("id"));
    }
    return ids;
  }
}
