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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code $score} and {@code $similarity} in a SQL MATCH: every row carries the value its own record matched with, the one SELECT gives it,
 * whatever the plan (prefetched or streamed root, root of an edge pattern, target of a hop, joined alias).
 */
class MatchScoreAndSimilarityTest {

  /**
   * {@code RETURN $score} read the context variable the last evaluation of a scoring {@code where:} left: the score of the last match on every row
   * when the node was prefetched (a type under the prefetch threshold), null when the node was the root of an edge pattern (its plan runs in a
   * child context), and the next row's score when the node was reached by a hop (the hop evaluates the next candidate before the row is projected).
   * <p>
   * Three {@code Doc} match {@code java} with three different scores, and each links to a {@code Tag}, two of which match {@code lang} with
   * different scores. The test runs with no other {@code Doc} (prefetched) and with 400 more (streamed).
   */
  // Regression: #14935
  @Nested
  class Score extends TestHelper {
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
    void aScoringAliasJoinedToTheRowsMatchedBeforeItKeepsItsScore(final int others) {
      graph(others);
      // Doc 0 -N-> Doc 1 -N-> Doc 2
      database.transaction(() -> {
        database.command("sql", "CREATE EDGE N FROM (SELECT FROM Doc WHERE k = 0) TO (SELECT FROM Doc WHERE k = 1)");
        database.command("sql", "CREATE EDGE N FROM (SELECT FROM Doc WHERE k = 1) TO (SELECT FROM Doc WHERE k = 2)");
      });
      final Map<Object, Object> docScores = scores("SELECT k AS key, $score AS s FROM Doc WHERE " + DOC_SEARCH);
      final String doc0;
      try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE k = 0")) {
        doc0 = rs.next().getIdentity().orElseThrow().toString();
      }

      // two hops walked only forward converge on b: d cannot be reached from a, so it is a root joined to the rows matched from a
      // (issue #15140). Rows: b = Doc 0 from d = Doc 0, b = Doc 1 from d = Doc 0 and from d = Doc 1
      // a d with no type: is no root candidate, so a, a RID, starts the schedule and d is joined
      final String converging = "MATCH {as: a, rid: " + doc0 + "%s}.out('N'){as: b, while: (t <> 'zzz'), maxDepth: 1}, "
          + "{%s as: d, where: (%s)}.out('N'){as: b, while: (t <> 'zzz'), maxDepth: 1} RETURN %s AS key, $score AS s";

      // the joined root is the scoring alias, its candidates buffered once for every row
      final String buffered = converging.formatted("", "", DOC_SEARCH, "d.k");
      assertThat(explain(buffered)).contains("+ JOIN d\n");
      assertThat(assertEveryRowHasTheScoreOfItsKey(buffered, docScores)).isEqualTo(3);

      // the joined root reads $matched, so its candidates are fetched again, and scored, for every row
      final String correlated = converging.formatted("", "type: Doc,", DOC_SEARCH + " AND $matched.a IS NOT NULL", "d.k");
      assertThat(explain(correlated)).contains("+ JOIN d (for every row)");
      assertThat(assertEveryRowHasTheScoreOfItsKey(correlated, docScores)).isEqualTo(3);

      // the scoring alias is bound before the join: its score follows every row the join extends. d keeps none, so the hop from it
      // is walked once per candidate (issue #15159)
      final String upstream = converging.formatted(", where: (" + DOC_SEARCH + ")", "", "k >= 0", "a.k");
      assertThat(explain(upstream)).contains("+ JOIN d BY HASH ON b\n");
      assertThat(assertEveryRowHasTheScoreOfItsKey(upstream, docScores)).isEqualTo(3);

      // the scoring alias is the joined one again, typed: here the schedule may start from either source, both answer the same
      final String typed = converging.formatted("", "type: Doc,", DOC_SEARCH, "d.k");
      assertThat(explain(typed)).contains("+ JOIN ");
      assertThat(assertEveryRowHasTheScoreOfItsKey(typed, docScores)).isEqualTo(3);
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 400 })
    void theScoreOrdersLimitsAndAggregatesTheRows(final int others) {
      graph(others);
      final Map<Object, Object> docScores = scores("SELECT k AS key, $score AS s FROM Doc WHERE " + DOC_SEARCH);
      final List<Object> byScore = new ArrayList<>(docScores.keySet());
      byScore.sort(Comparator.comparingDouble(key -> -((Number) docScores.get(key)).doubleValue()));
      final Object maxScore = docScores.get(byScore.get(0));

      // prefetched (or streamed) root, root of an edge pattern, target of a hop
      for (final String pattern : List.of("{type: Doc, as: d, where: (" + DOC_SEARCH + ")}",
          "{type: Doc, as: d, where: (" + DOC_SEARCH + ")}.out('L'){as: e}",
          "{type: Tag, as: e}.in('L'){type: Doc, as: d, where: (" + DOC_SEARCH + ")}")) {
        final List<Object> top = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", "MATCH " + pattern + " RETURN d.k AS key ORDER BY $score DESC LIMIT 2")) {
          while (rs.hasNext())
            top.add(rs.next().getProperty("key"));
        }
        assertThat(top).as(pattern).containsExactly(byScore.get(0), byScore.get(1));

        try (final ResultSet rs = database.query("sql", "MATCH " + pattern + " RETURN max($score) AS m")) {
          assertThat(rs.next().<Object>getProperty("m")).as(pattern).isEqualTo(maxScore);
          assertThat(rs.hasNext()).isFalse();
        }
      }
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

    /** Asserts that every row of {@code query} carries the score {@code scores} gives its key, and returns how many rows it answered. */
    private int assertEveryRowHasTheScoreOfItsKey(final String query, final Map<Object, Object> scores) {
      int rows = 0;
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object key = row.getProperty("key");
          assertThat(scores).as(query).containsKey(key);
          assertThat(row.<Object>getProperty("s")).as(query + " key " + key).isEqualTo(scores.get(key));
          rows++;
        }
      }
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * The {@code $similarity} twin of the above: {@code RETURN $similarity} read the context variable the last evaluation of a more-like-this
   * {@code where:} left.
   * <p>
   * Doc 0 is the source of the more-like-this search; Doc 1, 2 and 3 share one, two and three of its terms, so each has its own similarity. Each
   * Doc links to a Tag, two of which match {@code lang} with different scores. The test runs with no other Doc (prefetched) and with 400 more
   * (streamed).
   */
  // Regression: #15398
  @Nested
  class Similarity extends TestHelper {
    private static final String TAG_SEARCH = "SEARCH_INDEX('Tag[n]', 'lang') = true";

    private String docMore;

    @ParameterizedTest
    @ValueSource(ints = { 0, 400 })
    void everyRowCarriesTheSimilarityOfItsOwnMatch(final int others) {
      graph(others);
      final Map<Object, Object> similarities = docSimilarities();

      final String single = "MATCH {type: Doc, as: d, where: (" + docMore + ")} RETURN d.k AS key, $similarity AS s";
      assertThat(explain(single).contains("PREFETCH d")).isEqualTo(others == 0);
      assertThat(values(single)).isEqualTo(similarities);

      // the root of an edge pattern
      assertThat(values("MATCH {type: Doc, as: d, where: (" + docMore + ")}.out('L'){as: e} RETURN d.k AS key, $similarity AS s"))
          .isEqualTo(similarities);
      // the target of a hop
      assertThat(values("MATCH {type: Tag, as: e}.in('L'){type: Doc, as: d, where: (" + docMore + ")} RETURN d.k AS key, $similarity AS s"))
          .isEqualTo(similarities);
      // a disjoint pattern: the similarity of d follows it into every pair
      assertThat(values("MATCH {type: Doc, as: d, where: (" + docMore + ")}, {type: Tag, as: x, where: (n = 'misc')} "
          + "RETURN d.k AS key, $similarity AS s")).isEqualTo(similarities);
      // $score keeps working beside it
      assertThat(values("MATCH {type: Doc, as: d, where: (" + docMore + ")}.out('L'){as: e} RETURN d.k AS key, $score AS s"))
          .isEqualTo(docScores());
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 400 })
    void theSimilarityFollowsTheRowThroughOptionalRecursiveAndClosingHops(final int others) {
      graph(others);
      links();
      final Map<Object, Object> similarities = docSimilarities();

      final Map<Object, Object> optional = values("MATCH {type: Doc, as: a, where: (k < 4)}.out('N'){as: d, where: (" + docMore
          + "), optional: true} RETURN a.k AS key, $similarity AS s");
      final Map<Object, Object> expectedOptional = new LinkedHashMap<>();
      expectedOptional.put(0, null);
      expectedOptional.put(1, similarities.get(2));
      expectedOptional.put(2, similarities.get(3));
      expectedOptional.put(3, null);
      assertThat(optional).isEqualTo(expectedOptional);

      assertThat(values("MATCH {type: Doc, as: a, where: (k = 1)}.out('N'){as: d, where: (" + docMore + "), while: ($depth < 3)} "
          + "RETURN d.k AS key, $similarity AS s")).isEqualTo(similarities);

      // a closing hop back to the alias with the more-like-this where:
      final Map<Object, Object> ofTheLinkedDocs = new LinkedHashMap<>(similarities);
      ofTheLinkedDocs.remove(3);
      assertThat(values("MATCH {type: Doc, as: d, where: (" + docMore + ")}.out('N'){as: e}.in('N'){as: d} "
          + "RETURN d.k AS key, $similarity AS s")).isEqualTo(ofTheLinkedDocs);
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 400 })
    void anAliasJoinedToTheRowsMatchedBeforeItKeepsItsSimilarity(final int others) {
      graph(others);
      links();
      final Map<Object, Object> similarities = docSimilarities();
      final String doc1 = rid(1);

      // two hops walked only forward converge on b: d is a root joined to the rows matched from a.
      // Rows: b = Doc 1 from d = Doc 1, b = Doc 2 from d = Doc 1 and from d = Doc 2
      final String converging = "MATCH {as: a, rid: " + doc1 + "%s}.out('N'){as: b, while: (t <> 'zzz'), maxDepth: 1}, "
          + "{%s as: d, where: (%s)}.out('N'){as: b, while: (t <> 'zzz'), maxDepth: 1} RETURN %s AS key, $similarity AS s";

      // the joined root has the more-like-this where:, its candidates buffered once for every row
      final String buffered = converging.formatted("", "", docMore, "d.k");
      assertThat(explain(buffered)).contains("+ JOIN d\n");
      assertThat(assertEveryRowHasTheValueOfItsKey(buffered, similarities)).isEqualTo(3);

      // the joined root reads $matched, so its candidates are fetched again, and evaluated, for every row
      final String correlated = converging.formatted("", "type: Doc,", docMore + " AND $matched.a IS NOT NULL", "d.k");
      assertThat(explain(correlated)).contains("+ JOIN d (for every row)");
      assertThat(assertEveryRowHasTheValueOfItsKey(correlated, similarities)).isEqualTo(3);

      // the alias is bound before the join: its similarity follows every row the join extends. d keeps none, so the hop from it is
      // walked once per candidate (issue #15159)
      final String upstream = converging.formatted(", where: (" + docMore + ")", "", "k >= 0", "a.k");
      assertThat(explain(upstream)).contains("+ JOIN d BY HASH ON b\n");
      assertThat(assertEveryRowHasTheValueOfItsKey(upstream, similarities)).isEqualTo(3);
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 400 })
    void scoreAndSimilarityComeFromTheirOwnAliases(final int others) {
      graph(others);
      final Map<Object, Object> similarities = docSimilarities();
      final Map<Object, Object> docScores = docScores();
      final Map<Object, Object> tagScores = new LinkedHashMap<>();
      try (final ResultSet rs = database.query("sql", "SELECT n AS key, $score AS s FROM Tag WHERE " + TAG_SEARCH)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          tagScores.put(row.getProperty("key"), row.getProperty("s"));
        }
      }
      assertThat(tagScores).hasSize(2);
      assertThat(tagScores.values()).doesNotHaveDuplicates();

      // the last alias written with a scoring where: gives $score (the Tag), the last with a more-like-this one $similarity (the Doc)
      for (final String query : List.of(
          "MATCH {type: Doc, as: d, where: (" + docMore + ")}.out('L'){type: Tag, as: e, where: (" + TAG_SEARCH + ")} "
              + "RETURN d.k AS k, e.n AS n, $score AS score, $similarity AS sim",
          "MATCH {type: Tag, as: e}.in('L'){type: Doc, as: d, where: (" + docMore + ")}, {as: d}.out('L'){as: e, where: (" + TAG_SEARCH
              + ")} RETURN d.k AS k, e.n AS n, $score AS score, $similarity AS sim")) {
        int rows = 0;
        try (final ResultSet rs = database.query("sql", query)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            assertThat(row.<Object>getProperty("score")).as(query).isEqualTo(tagScores.get(row.getProperty("n")));
            assertThat(row.<Object>getProperty("sim")).as(query).isEqualTo(similarities.get(row.getProperty("k")));
            rows++;
          }
        }
        assertThat(rows).as(query).isEqualTo(2);
      }

      // the Tag is written first, the Doc last: both come from the Doc
      final String docLast = "MATCH {type: Tag, as: e, where: (" + TAG_SEARCH + ")}.in('L'){type: Doc, as: d, where: (" + docMore
          + ")} RETURN d.k AS k, $score AS score, $similarity AS sim";
      int rows = 0;
      try (final ResultSet rs = database.query("sql", docLast)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.<Object>getProperty("score")).as(docLast).isEqualTo(docScores.get(row.getProperty("k")));
          assertThat(row.<Object>getProperty("sim")).as(docLast).isEqualTo(similarities.get(row.getProperty("k")));
          rows++;
        }
      }
      assertThat(rows).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 400 })
    void theSimilarityOrdersAndAggregatesTheRows(final int others) {
      graph(others);
      final Map<Object, Object> similarities = docSimilarities();
      final List<Object> bySimilarity = new ArrayList<>(similarities.keySet());
      bySimilarity.sort(Comparator.comparingDouble(key -> -((Number) similarities.get(key)).doubleValue()));
      final Object min = similarities.get(bySimilarity.get(bySimilarity.size() - 1));

      for (final String pattern : List.of("{type: Doc, as: d, where: (" + docMore + ")}",
          "{type: Doc, as: d, where: (" + docMore + ")}.out('L'){as: e}",
          "{type: Tag, as: e}.in('L'){type: Doc, as: d, where: (" + docMore + ")}")) {
        final List<Object> top = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", "MATCH " + pattern + " RETURN d.k AS key ORDER BY $similarity DESC LIMIT 2")) {
          while (rs.hasNext())
            top.add(rs.next().getProperty("key"));
        }
        assertThat(top).as(pattern).containsExactly(bySimilarity.get(0), bySimilarity.get(1));

        try (final ResultSet rs = database.query("sql", "MATCH " + pattern + " RETURN min($similarity) AS m")) {
          assertThat(rs.next().<Object>getProperty("m")).as(pattern).isEqualTo(min);
          assertThat(rs.hasNext()).isFalse();
        }
      }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 400 })
    void aMatchWithoutMoreLikeThisHasNoSimilarity(final int others) {
      graph(others);
      try (final ResultSet rs = database.query("sql",
          "MATCH {type: Doc, as: d}.out('L'){type: Tag, as: e, where: (" + TAG_SEARCH + ")} RETURN $similarity AS s, $score AS score")) {
        int rows = 0;
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.<Object>getProperty("s")).isNull();
          assertThat(row.<Object>getProperty("score")).isNotNull();
          rows++;
        }
        assertThat(rows).isEqualTo(2);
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
      database.transaction(() -> {
        final String[] texts = { "java python ruby", "java", "java python go", "java python ruby perl" };
        final String[] tags = { "source", "lang", "lang lang code", "misc" };
        for (int k = 0; k < texts.length; k++) {
          database.command("sql", "CREATE VERTEX Doc SET k = ?, t = ?", k, texts[k]);
          database.command("sql", "CREATE VERTEX Tag SET n = ?", tags[k]);
          database.command("sql", "CREATE EDGE L FROM (SELECT FROM Doc WHERE k = ?) TO (SELECT FROM Tag WHERE n = ?)", k, tags[k]);
        }
        for (int i = 0; i < others; i++)
          database.command("sql", "CREATE VERTEX Doc SET k = ?, t = 'other'", 100 + i);
      });
      docMore = "SEARCH_INDEX_MORE('Doc[t]', [" + rid(0) + "], {'minTermFreq': 1, 'minDocFreq': 1}) = true";
    }

    /** Doc 1 -N-> Doc 2 -N-> Doc 3. */
    private void links() {
      database.transaction(() -> {
        database.command("sql", "CREATE EDGE N FROM (SELECT FROM Doc WHERE k = 1) TO (SELECT FROM Doc WHERE k = 2)");
        database.command("sql", "CREATE EDGE N FROM (SELECT FROM Doc WHERE k = 2) TO (SELECT FROM Doc WHERE k = 3)");
      });
    }

    private Map<Object, Object> docSimilarities() {
      final Map<Object, Object> similarities = values("SELECT k AS key, $similarity AS s FROM Doc WHERE " + docMore);
      // distinct similarities, or a row answering another row's similarity would pass
      assertThat(similarities).hasSize(3);
      assertThat(similarities.values()).doesNotHaveDuplicates();
      return similarities;
    }

    private Map<Object, Object> docScores() {
      return values("SELECT k AS key, $score AS s FROM Doc WHERE " + docMore);
    }

    private String rid(final int k) {
      try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE k = ?", k)) {
        return rs.next().getIdentity().orElseThrow().toString();
      }
    }

    private Map<Object, Object> values(final String query) {
      final Map<Object, Object> values = new LinkedHashMap<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.put(row.getProperty("key"), row.getProperty("s"));
        }
      }
      return values;
    }

    /** Asserts that every row of {@code query} carries the value {@code values} gives its key, and returns how many rows it answered. */
    private int assertEveryRowHasTheValueOfItsKey(final String query, final Map<Object, Object> values) {
      int rows = 0;
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object key = row.getProperty("key");
          assertThat(values).as(query).containsKey(key);
          assertThat(row.<Object>getProperty("s")).as(query + " key " + key).isEqualTo(values.get(key));
          rows++;
        }
      }
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }
}
