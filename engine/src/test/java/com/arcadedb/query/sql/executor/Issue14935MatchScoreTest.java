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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #14935. {@code RETURN $score} in a MATCH read the context variable the last evaluation of a scoring
 * {@code where:} left: the score of the last match on every row when the node was prefetched (a type under the prefetch
 * threshold), null when the node was the root of an edge pattern (its plan runs in a child context), and the next row's score
 * when the node was reached by a hop (the hop evaluates the next candidate before the row is projected). Every row must carry
 * the score its own record matched with, the one SELECT gives it, whatever the plan.
 * <p>
 * Three {@code Doc} match {@code java} with three different scores, and each links to a {@code Tag}, two of which match
 * {@code lang} with different scores. The test runs with no other {@code Doc} (prefetched) and with 400 more (streamed).
 */
class Issue14935MatchScoreTest extends TestHelper {
  private static final String DOC_SEARCH = "SEARCH_INDEX('Doc[t]', 'java') = true";
  private static final String TAG_SEARCH = "SEARCH_INDEX('Tag[n]', 'lang') = true";

  @ParameterizedTest
  @ValueSource(ints = { 0, 400 })
  void everyRowCarriesTheScoreOfItsOwnMatch(final int others) {
    graph(others);
    final Map<Object, Object> docScores = scores("SELECT k AS key, $score AS s FROM Doc WHERE " + DOC_SEARCH);
    final Map<Object, Object> tagScores = scores("SELECT n AS key, $score AS s FROM Tag WHERE " + TAG_SEARCH);
    // distinct scores, or a row answering another row's score would pass
    assertThat(docScores).hasSize(3);
    assertThat(docScores.values()).doesNotHaveDuplicates();
    assertThat(tagScores).hasSize(2);
    assertThat(tagScores.values()).doesNotHaveDuplicates();

    final String single = "MATCH {type: Doc, as: d, where: (" + DOC_SEARCH + ")} RETURN d.k AS key, $score AS s";
    assertThat(explain(single).contains("PREFETCH d")).isEqualTo(others == 0);

    assertThat(scores(single)).isEqualTo(docScores);
    // the root of an edge pattern
    assertThat(scores("MATCH {type: Doc, as: d, where: (" + DOC_SEARCH + ")}.out('L'){as: e} RETURN d.k AS key, $score AS s"))
        .isEqualTo(docScores);
    // the target of a hop, walked backwards and forwards
    assertThat(scores("MATCH {type: Tag, as: e}.in('L'){type: Doc, as: d, where: (" + DOC_SEARCH + ")} RETURN d.k AS key, $score AS s"))
        .isEqualTo(docScores);
    assertThat(scores("MATCH {type: Doc, as: d}.out('L'){type: Tag, as: e, where: (" + TAG_SEARCH + ")} RETURN e.n AS key, $score AS s"))
        .isEqualTo(tagScores);
    // a disjoint pattern: the score of d follows it into every pair
    assertThat(scores("MATCH {type: Doc, as: d, where: (" + DOC_SEARCH + ")}, {type: Tag, as: x, where: (n = 'misc')} "
        + "RETURN d.k AS key, $score AS s")).isEqualTo(docScores);
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 400 })
  void theScoreFollowsTheRowThroughOptionalRecursiveClosingAndCorrelatedHops(final int others) {
    graph(others);
    // Doc 0 -N-> Doc 1 -N-> Doc 2
    database.transaction(() -> {
      database.command("sql", "CREATE EDGE N FROM (SELECT FROM Doc WHERE k = 0) TO (SELECT FROM Doc WHERE k = 1)");
      database.command("sql", "CREATE EDGE N FROM (SELECT FROM Doc WHERE k = 1) TO (SELECT FROM Doc WHERE k = 2)");
    });
    final Map<Object, Object> docScores = scores("SELECT k AS key, $score AS s FROM Doc WHERE " + DOC_SEARCH);

    final Map<Object, Object> optional = scores("MATCH {type: Doc, as: a, where: (k < 3)}.out('N'){as: d, where: (" + DOC_SEARCH
        + "), optional: true} RETURN a.k AS key, $score AS s");
    final Map<Object, Object> expectedOptional = new LinkedHashMap<>();
    expectedOptional.put(0, docScores.get(1));
    expectedOptional.put(1, docScores.get(2));
    expectedOptional.put(2, null);
    assertThat(optional).isEqualTo(expectedOptional);

    assertThat(scores("MATCH {type: Doc, as: a, where: (k = 0)}.out('N'){as: d, where: (" + DOC_SEARCH + "), while: ($depth < 3)} "
        + "RETURN d.k AS key, $score AS s")).isEqualTo(docScores);

    // a closing hop back to the scoring alias
    final Map<Object, Object> scoresOfTheLinkedDocs = new LinkedHashMap<>(docScores);
    scoresOfTheLinkedDocs.remove(2);
    assertThat(scores("MATCH {type: Doc, as: d, where: (" + DOC_SEARCH + ")}.out('N'){as: e}.in('N'){as: d} RETURN d.k AS key, $score AS s"))
        .isEqualTo(scoresOfTheLinkedDocs);

    // every Doc links to the Tag 'all', which the correlated leg reads: its rows are replayed for each Doc, never with its score
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX Tag SET n = 'all'");
      database.command("sql", "CREATE EDGE L FROM (SELECT FROM Doc WHERE k < 3) TO (SELECT FROM Tag WHERE n = 'all')");
      database.command("sql", "CREATE VERTEX X SET v = 'all'");
    });
    assertThat(scores("MATCH {type: Doc, as: d, where: (" + DOC_SEARCH + ")}.out('L'){as: e, where: (n = 'all')}, "
        + "{type: X, as: x, where: (v = $matched.e.n)} RETURN d.k AS key, $score AS s")).isEqualTo(docScores);
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 400 })
  void withTwoScoringAliasesTheLastOneWrittenGivesTheScore(final int others) {
    graph(others);
    final Map<Object, Object> tagScores = scores("SELECT n AS key, $score AS s FROM Tag WHERE " + TAG_SEARCH);
    final Map<Object, Object> docScores = scores("SELECT k AS key, $score AS s FROM Doc WHERE " + DOC_SEARCH);

    // as the last scoring operand of an AND does in SELECT, whatever end the plan starts from
    assertThat(scores("MATCH {type: Doc, as: d, where: (" + DOC_SEARCH + ")}.out('L'){type: Tag, as: e, where: (" + TAG_SEARCH + ")} "
        + "RETURN e.n AS key, $score AS s")).isEqualTo(tagScores);
    final Map<Object, Object> scoresOfTheLinkedDocs = new LinkedHashMap<>(docScores);
    scoresOfTheLinkedDocs.remove(2);
    assertThat(scores("MATCH {type: Tag, as: e, where: (" + TAG_SEARCH + ")}.in('L'){type: Doc, as: d, where: (" + DOC_SEARCH + ")} "
        + "RETURN d.k AS key, $score AS s")).isEqualTo(scoresOfTheLinkedDocs);
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 400 })
  void aMatchWithoutSearchHasNoScore(final int others) {
    graph(others);
    try (final ResultSet rs = database.query("sql", "MATCH {type: Doc, as: d, where: (k < 3)}.out('L'){as: e} RETURN $score AS s")) {
      int rows = 0;
      while (rs.hasNext()) {
        assertThat(rs.next().<Object>getProperty("s")).isNull();
        rows++;
      }
      assertThat(rows).isEqualTo(3);
    }
  }

  private void graph(final int others) {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.k INTEGER");
    database.command("sql", "CREATE PROPERTY Doc.t STRING");
    database.command("sql", "CREATE INDEX ON Doc (t) FULL_TEXT");
    database.command("sql", "CREATE VERTEX TYPE Tag");
    database.command("sql", "CREATE PROPERTY Tag.n STRING");
    database.command("sql", "CREATE INDEX ON Tag (n) FULL_TEXT");
    database.command("sql", "CREATE EDGE TYPE L");
    database.command("sql", "CREATE EDGE TYPE N");
    database.command("sql", "CREATE VERTEX TYPE X");
    database.transaction(() -> {
      final String[] texts = { "java", "java python", "java python ruby go" };
      final String[] tags = { "lang", "lang lang code", "misc" };
      for (int k = 0; k < texts.length; k++) {
        database.command("sql", "CREATE VERTEX Doc SET k = ?, t = ?", k, texts[k]);
        database.command("sql", "CREATE VERTEX Tag SET n = ?", tags[k]);
        database.command("sql", "CREATE EDGE L FROM (SELECT FROM Doc WHERE k = ?) TO (SELECT FROM Tag WHERE n = ?)", k, tags[k]);
      }
      for (int i = 0; i < others; i++)
        database.command("sql", "CREATE VERTEX Doc SET k = ?, t = 'other'", 100 + i);
    });
  }

  private Map<Object, Object> scores(final String query) {
    final Map<Object, Object> scores = new LinkedHashMap<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        scores.put(row.getProperty("key"), row.getProperty("s"));
      }
    }
    return scores;
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
