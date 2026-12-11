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
package com.arcadedb.function.sql.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #14930: a negated full-text condition wrote its own {@code $score} (0 on every record the NOT keeps) over the
 * score the positive search had set, so {@code a AND NOT b} answered 0 on every row while {@code a AND b = false} kept the score
 * of {@code a}. A negated more-like-this search reset {@code $similarity} the same way.
 */
class Issue14930NotSearchIndexScoreTest extends TestHelper {
  private static final String JAVA   = "SEARCH_INDEX('Doc[t]', 'java') = true";
  private static final String PYTHON = "SEARCH_INDEX('Doc[t]', 'python') = true";
  private static final String CONFIG = "{'minTermFreq': 1, 'minDocFreq': 1}";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.k INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.t STRING");
      database.command("sql", "CREATE INDEX ON Doc (t) FULL_TEXT");
      final String[] texts = { "java python", "java", "java ruby go", "ruby" };
      for (int k = 0; k < texts.length; k++)
        database.command("sql", "INSERT INTO Doc SET k = ?, t = ?", k, texts[k]);

      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");
      database.command("sql", "INSERT INTO Article SET title = 'graph database', body = 'graph database engine with vertices and edges'");
      database.command("sql", "INSERT INTO Article SET title = 'graph engine', body = 'a graph database engine for vertices'");
      database.command("sql", "INSERT INTO Article SET title = 'cooking', body = 'pasta recipes and sauces'");
      database.command("sql", "INSERT INTO Article SET title = 'graph theory', body = 'vertices edges graph database'");
      database.command("sql", "INSERT INTO Article SET title = 'graph pasta', body = 'graph pasta'");
    });
  }

  @Test
  void aNegatedSearchKeepsTheScoreOfThePositiveOne() {
    final Map<Integer, Float> expected = scores("SELECT k, $score AS s FROM Doc WHERE SEARCH_INDEX('Doc[t]', 'java -python') = true");
    assertThat(expected).containsOnlyKeys(1, 2);
    assertThat(expected.values()).allSatisfy(score -> assertThat(score).isGreaterThan(0f));
    assertThat(scores("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND SEARCH_INDEX('Doc[t]', 'python') = false"))
        .isEqualTo(expected);

    final String rids = "[" + database.query("sql", "SELECT @rid AS rid FROM Doc ORDER BY k").stream()
        .map(r -> r.getProperty("rid").toString()).collect(Collectors.joining(", ")) + "]";
    for (final String query : new String[] {
        "SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT " + PYTHON,
        "SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT (" + PYTHON + ")",
        "SELECT k, $score AS s FROM Doc WHERE NOT " + PYTHON + " AND " + JAVA,
        "SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT " + PYTHON + " AND k >= 0",
        // a RID-list target evaluates the operands in the written order, both ways
        "SELECT k, $score AS s FROM " + rids + " WHERE " + JAVA + " AND NOT " + PYTHON,
        "SELECT k, $score AS s FROM " + rids + " WHERE NOT " + PYTHON + " AND " + JAVA,
        // a compound negated operand whose search matches must not leak that score either
        "SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT (" + PYTHON + " AND k = 9) AND k > 0",
        "SELECT k, $score AS s FROM Doc WHERE SEARCH_FIELDS(['t'], 'java') = true AND NOT SEARCH_FIELDS(['t'], 'python') = true" })
      assertThat(scores(query)).as(query).isEqualTo(expected);

    final Map<Integer, Float> java = scores("SELECT k, $score AS s FROM Doc WHERE " + JAVA);
    assertThat(scores("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT (" + PYTHON + " AND k = 9)")).isEqualTo(java);
  }

  @Test
  void orderByScoreFollowsThePositiveSearch() {
    final List<Integer> ascending = new ArrayList<>(
        scores("SELECT k, $score AS s FROM Doc WHERE SEARCH_INDEX('Doc[t]', 'java -python') = true ORDER BY $score ASC").keySet());
    assertThat(ascending).containsExactly(2, 1);
    assertThat(new ArrayList<>(
        scores("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT " + PYTHON + " ORDER BY $score ASC").keySet()))
        .isEqualTo(ascending);
    assertThat(new ArrayList<>(
        scores("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT " + PYTHON + " ORDER BY $score DESC").keySet()))
        .containsExactly(1, 2);
  }

  /** A record matched only through the negation still gets 0, as before. */
  @Test
  void aRecordMatchedOnlyByTheNegationGetsZero() {
    final Map<Integer, Float> java = scores("SELECT k, $score AS s FROM Doc WHERE " + JAVA);
    final Map<Integer, Float> expected = new LinkedHashMap<>(java);
    expected.put(3, 0f);
    assertThat(scores("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " OR NOT " + PYTHON + " ORDER BY k")).isEqualTo(expected);
    assertThat(scores("SELECT k, $score AS s FROM Doc WHERE NOT " + PYTHON + " ORDER BY k")).isEqualTo(
        Map.of(1, 0f, 2, 0f, 3, 0f));
  }

  @Test
  void aNegatedMoreLikeThisSearchKeepsTheScoreAndSimilarity() {
    final String source = rid("graph database");
    final String cooking = rid("cooking");
    final String more = "SEARCH_INDEX_MORE('Article[title,body]', [" + source + "], " + CONFIG + ") = true";
    final String moreCooking = "SEARCH_INDEX_MORE('Article[title,body]', [" + cooking + "], " + CONFIG + ") = true";

    final Map<String, List<Float>> alone = similarities(more);
    final Map<String, List<Float>> excluded = similarities(moreCooking);
    final Map<String, List<Float>> expected = new LinkedHashMap<>(alone);
    expected.keySet().removeAll(excluded.keySet());
    // the precondition: the negation drops a record, and keeps others with a score and a similarity
    assertThat(expected.size()).isGreaterThan(0).isLessThan(alone.size());
    assertThat(expected.values()).allSatisfy(s -> {
      assertThat(s.get(0)).isGreaterThan(0f);
      assertThat(s.get(1)).isGreaterThan(0f);
    });

    assertThat(similarities(more + " AND NOT " + moreCooking)).isEqualTo(expected);
    assertThat(similarities("NOT " + moreCooking + " AND " + more)).isEqualTo(expected);
  }

  private String rid(final String title) {
    return database.query("sql", "SELECT @rid AS rid FROM Article WHERE title = ?", title).next().getProperty("rid").toString();
  }

  private Map<Integer, Float> scores(final String query) {
    final Map<Integer, Float> result = new LinkedHashMap<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        result.put(row.<Integer>getProperty("k"), ((Number) row.getProperty("s")).floatValue());
      }
    }
    return result;
  }

  private Map<String, List<Float>> similarities(final String where) {
    final Map<String, List<Float>> result = new LinkedHashMap<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT title, $score AS s, $similarity AS m FROM Article WHERE " + where + " ORDER BY title")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        result.put(row.getProperty("title"),
            List.of(((Number) row.getProperty("s")).floatValue(), ((Number) row.getProperty("m")).floatValue()));
      }
    }
    return result;
  }
}
