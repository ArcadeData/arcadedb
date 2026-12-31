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
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the {@code $score} an OR of full-text search arms gives a record that several arms match: the best
 * of their scores on every execution path (merged by score, evaluated per row, run one branch after the other), also when an
 * arm is a SEARCH_INDEX_MORE / SEARCH_FIELDS_MORE that sets {@code $score} and {@code $similarity}.
 */
class FullTextOrScoreTest extends TestHelper {
  /*
   * Regression test for #11618: a record matching several SEARCH_INDEX arms of an OR got its best score when the branches were
   * merged by score, but the score of the first arm that matched when the OR was evaluated per row (a RID list target) or when
   * the branches ran one after the other and a DISTINCT kept the first copy (another ORDER BY, DISTINCT, a plain arm).
   */
  private static final String A = "SEARCH_INDEX('Chunk[text]', 'capital') = true";
  private static final String B = "SEARCH_INDEX('Chunk[questions]', 'capital') = true";

  private void createChunks() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Chunk");
      database.command("sql", "CREATE PROPERTY Chunk.name STRING");
      database.command("sql", "CREATE PROPERTY Chunk.text STRING");
      database.command("sql", "CREATE PROPERTY Chunk.questions STRING");
      database.command("sql", "CREATE INDEX ON Chunk (text) FULL_TEXT");
      database.command("sql", "CREATE INDEX ON Chunk (questions) FULL_TEXT");
      insert("both", "capital requirements overview", "capital capital capital ratio");
      insert("bothTextBest", "capital", "capital requirements overview and more words");
      insert("textOnly", "capital", "unrelated words here");
      insert("questionsOnly", "unrelated words here", "capital");
      for (int i = 0; i < 20; i++)
        insert("filler" + i, "filler text " + i, "filler question " + i);
    });
  }

  // Regression: #11618
  @Test
  void aRecordMatchingSeveralArmsGetsItsBestScoreWhateverThePlan() {
    createChunks();
    final Map<String, Float> text = scores("SELECT name, $score AS score FROM Chunk WHERE " + A);
    final Map<String, Float> questions = scores("SELECT name, $score AS score FROM Chunk WHERE " + B);
    final Map<String, Float> best = new HashMap<>(text);
    questions.forEach((name, score) -> best.merge(name, score, Math::max));
    assertThat(best).containsOnlyKeys("both", "bothTextBest", "textOnly", "questionsOnly");
    // the corpus has a record whose best arm is each of the two
    assertThat(questions.get("both")).isGreaterThan(text.get("both"));
    assertThat(text.get("bothTextBest")).isGreaterThan(questions.get("bothTextBest"));

    final String rids = "[" + database.query("sql", "SELECT @rid AS rid FROM Chunk WHERE name NOT LIKE 'filler%'").stream()
        .map(r -> r.getProperty("rid").toString()).collect(Collectors.joining(", ")) + "]";
    for (final String query : new String[] {
        "SELECT name, $score AS score FROM Chunk WHERE " + A + " OR " + B,
        "SELECT name, $score AS score FROM Chunk WHERE " + A + " OR " + B + " ORDER BY $score DESC LIMIT 10",
        "SELECT name, $score AS score FROM " + rids + " WHERE " + A + " OR " + B,
        "SELECT name, $score AS score FROM " + rids + " WHERE " + B + " OR " + A,
        "SELECT name, $score AS score FROM " + rids + " WHERE (" + A + " OR " + B + ") ORDER BY $score DESC",
        "SELECT name, $score AS score FROM Chunk WHERE " + A + " OR " + B + " ORDER BY name",
        "SELECT name, $score AS score FROM Chunk WHERE " + B + " OR " + A + " ORDER BY name",
        "SELECT name, $score AS score FROM Chunk WHERE " + A + " OR " + B + " ORDER BY $score ASC",
        "SELECT DISTINCT name, $score AS score FROM Chunk WHERE " + A + " OR " + B,
        "SELECT name, $score AS score FROM Chunk WHERE " + A + " OR " + B + " OR name = 'nope'",
        "SELECT name, $score AS score FROM Chunk WHERE " + A + " OR (" + B + " AND name IS NOT NULL)" })
      assertThat(scores(query)).as(query).isEqualTo(best);
  }

  // Regression: #11618
  /** An arm that matches nothing does not lower or clear the score of the arm that matched. */
  @Test
  void aNonMatchingArmKeepsTheScoreOfTheMatchingOne() {
    createChunks();
    final Map<String, Float> text = scores("SELECT name, $score AS score FROM Chunk WHERE " + A);
    final String rid = database.query("sql", "SELECT @rid AS rid FROM Chunk WHERE name = 'textOnly'").next().getProperty("rid")
        .toString();
    assertThat(scores("SELECT name, $score AS score FROM [" + rid + "] WHERE " + A + " OR " + B)).isEqualTo(
        Map.of("textOnly", text.get("textOnly")));
  }

  // Regression: #11618
  /** A scoring call on the right-hand side of its condition scores as one on the left does. */
  @Test
  void aScoringCallOnTheRightOfItsConditionKeepsItsScore() {
    createChunks();
    final Map<String, Float> text = scores("SELECT name, $score AS score FROM Chunk WHERE " + A);
    final String rid = database.query("sql", "SELECT @rid AS rid FROM Chunk WHERE name = 'textOnly'").next().getProperty("rid")
        .toString();
    assertThat(scores("SELECT name, $score AS score FROM [" + rid + "] WHERE true = SEARCH_INDEX('Chunk[text]', 'capital') OR " + B))
        .isEqualTo(Map.of("textOnly", text.get("textOnly")));
  }

  // Regression: #11618
  /** A record matched only by an arm that does not score gets 0, not the score left by the record before it. */
  @Test
  void aRecordMatchedOnlyByAPlainArmGetsZero() {
    createChunks();
    final Map<String, Float> text = scores("SELECT name, $score AS score FROM Chunk WHERE " + A);
    final String rids = "[" + database.query("sql",
            "SELECT @rid AS rid FROM Chunk WHERE name IN ['textOnly', 'questionsOnly', 'filler1'] ORDER BY name DESC").stream()
        .map(r -> r.getProperty("rid").toString()).collect(Collectors.joining(", ")) + "]";
    final Map<String, Float> expected = Map.of("textOnly", text.get("textOnly"), "questionsOnly", 0f, "filler1", 0f);
    assertThat(scores("SELECT name, $score AS score FROM " + rids + " WHERE name IN ['questionsOnly', 'filler1'] OR " + A))
        .isEqualTo(expected);
    final Map<String, Float> everyMatch = new HashMap<>(expected);
    everyMatch.put("both", text.get("both"));
    everyMatch.put("bothTextBest", text.get("bothTextBest"));
    assertThat(scores("SELECT name, $score AS score FROM Chunk WHERE name IN ['questionsOnly', 'filler1'] OR " + A
        + " ORDER BY name")).isEqualTo(everyMatch);
  }

  // Regression: #11618
  /**
   * Setting the scores again does not filter the rows again: an arm an index answered with its own semantics, as a full-text
   * index answers CONTAINSTEXT ignoring case, keeps every row it returned.
   */
  @Test
  void rescoringKeepsTheRowsAnIndexedArmReturned() {
    createChunks();
    final Set<String> containsText = scores("SELECT name, 0 AS score FROM Chunk WHERE questions CONTAINSTEXT 'CAPITAL'").keySet();
    assertThat(containsText).contains("questionsOnly");
    final Set<String> expected = new HashSet<>(scores("SELECT name, $score AS score FROM Chunk WHERE " + A).keySet());
    expected.addAll(containsText);
    for (final String orderBy : new String[] { "", " ORDER BY name" })
      assertThat(scores("SELECT name, $score AS score FROM Chunk WHERE " + A + " OR questions CONTAINSTEXT 'CAPITAL'" + orderBy)
          .keySet()).as(orderBy).isEqualTo(expected);
  }

  // Regression: #11618
  /**
   * An arm an index answered keeps the score it served a record with, though the arm is false on the record: the full-text
   * index answers CONTAINSTEXT ignoring case, the record does not. A record only a plain arm matched gets 0. The arm serves
   * the record first: a branch that comes after the one that served a record does not change its score.
   */
  @Test
  void anArmFalseOnTheRecordKeepsTheScoreItServedWith() {
    createChunks();
    final String indexed = "questions CONTAINSTEXT 'CAPITAL' AND true = SEARCH_INDEX('Chunk[text]', 'capital')";
    final Map<String, Float> served = scores("SELECT name, $score AS score FROM Chunk WHERE " + indexed);
    final Map<String, Float> questions = scores("SELECT name, $score AS score FROM Chunk WHERE " + B);
    final Map<String, Float> best = new HashMap<>(served);
    questions.forEach((name, score) -> best.merge(name, score, Math::max));
    assertThat(served.get("bothTextBest")).isGreaterThan(questions.get("bothTextBest"));
    for (final String query : new String[] {
        "SELECT name, $score AS score FROM Chunk WHERE " + indexed + " OR " + B,
        "SELECT name, $score AS score FROM Chunk WHERE " + indexed + " OR " + B + " ORDER BY name" })
      assertThat(scores(query)).as(query).isEqualTo(best);

    final Map<String, Float> expected = new HashMap<>(scores("SELECT name, $score AS score FROM Chunk WHERE " + A));
    expected.put("questionsOnly", 0f);
    assertThat(scores("SELECT name, $score AS score FROM Chunk WHERE " + A + " OR text CONTAINSTEXT 'unrelated' ORDER BY name"))
        .isEqualTo(expected);
  }

  // Regression: #11618
  /** A scoring OR nested under an AND that has its own scoring arm does not wipe that arm's score when only a plain arm matched. */
  @Test
  void aNestedOrMatchedByAPlainArmKeepsTheScoreOfASiblingAndArm() {
    createChunks();
    final Map<String, Float> text = scores("SELECT name, $score AS score FROM Chunk WHERE " + A);
    final String rid = database.query("sql", "SELECT @rid AS rid FROM Chunk WHERE name = 'textOnly'").next().getProperty("rid")
        .toString();
    final String where = A + " AND (name = 'textOnly' OR " + B + ")";
    final Map<String, Float> expected = Map.of("textOnly", text.get("textOnly"));
    assertThat(text.get("textOnly")).isGreaterThan(0f);
    assertThat(scores("SELECT name, $score AS score FROM [" + rid + "] WHERE " + where)).as("RID list").isEqualTo(expected);
    assertThat(scores("SELECT name, $score AS score FROM [" + rid + "] WHERE (name = 'textOnly' OR " + B + ") AND " + A)).as(
        "RID list, OR first").isNotEmpty();
    final Map<String, Float> typeScores = scores("SELECT name, $score AS score FROM Chunk WHERE " + where);
    assertThat(typeScores.get("textOnly")).as("type target").isEqualTo(text.get("textOnly"));
  }

  private void insert(final String name, final String text, final String questions) {
    database.command("sql", "INSERT INTO Chunk SET name = ?, text = ?, questions = ?", name, text, questions);
  }

  private Map<String, Float> scores(final String query) {
    final Map<String, Float> scores = new HashMap<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        scores.put(row.getProperty("name"), row.<Number>getProperty("score").floatValue());
      }
    }
    return scores;
  }

  /*
   * Regression test for #11773: since #11618 an OR evaluates every arm that sets {@code $score} and gives a matching record the
   * best of their scores, but only SEARCH_INDEX / SEARCH_FIELDS were known to set it. A record matched only by a
   * SEARCH_INDEX_MORE / SEARCH_FIELDS_MORE arm was then given {@code $score = 0}, and its {@code $similarity} was not combined.
   */
  private static final String CONFIG = "{'minTermFreq': 1, 'minDocFreq': 1}";

  private RID source;

  private void createArticles() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");
      source = insertMoreLikeThis("graph database", "graph database engine with vertices and edges");
      insertMoreLikeThis("graph engine", "a graph database engine for vertices");
      insertMoreLikeThis("cooking", "pasta recipes and sauces");
      insertMoreLikeThis("graph theory", "vertices edges graph database");
    });
  }

  private String indexMore() {
    return "SEARCH_INDEX_MORE('Article[title,body]', [" + source + "], " + CONFIG + ") = true";
  }

  private String fieldsMore() {
    return "SEARCH_FIELDS_MORE(['title', 'body'], [" + source + "], " + CONFIG + ") = true";
  }

  // Regression: #11773
  @Test
  void aSearchIndexMoreArmKeepsItsScoreAndSimilarityInAScoringOr() {
    createArticles();
    final Map<String, List<Float>> alone = scoresMoreLikeThis(indexMore());
    assertThat(alone).isNotEmpty();
    assertThat(alone.values()).allSatisfy(s -> assertThat(s.get(0)).isGreaterThan(0f));

    // An arm that matches nothing: every record keeps the more-like-this score and similarity.
    assertThat(scoresMoreLikeThis(indexMore() + " OR SEARCH_INDEX('Article[title,body]', 'zzzz')")).isEqualTo(alone);
    assertThat(scoresMoreLikeThis("SEARCH_INDEX('Article[title,body]', 'zzzz') OR " + indexMore())).isEqualTo(alone);
    // Inside an AND.
    assertThat(scoresMoreLikeThis("(" + indexMore() + " OR SEARCH_INDEX('Article[title,body]', 'zzzz')) AND title IS NOT NULL")).isEqualTo(
        alone);
  }

  // Regression: #11773
  @Test
  void aSearchFieldsMoreArmKeepsItsScoreAndSimilarityInAScoringOr() {
    createArticles();
    final Map<String, List<Float>> alone = scoresMoreLikeThis(fieldsMore());
    assertThat(alone).isNotEmpty();
    assertThat(alone.values()).allSatisfy(s -> assertThat(s.get(0)).isGreaterThan(0f));

    assertThat(scoresMoreLikeThis(fieldsMore() + " OR SEARCH_FIELDS(['title', 'body'], 'zzzz')")).isEqualTo(alone);
    assertThat(scoresMoreLikeThis("SEARCH_INDEX('Article[title,body]', 'zzzz') OR " + fieldsMore())).isEqualTo(alone);
  }

  // Regression: #11773
  @Test
  void aRecordMatchedByBothKindsOfArmGetsTheBestScore() {
    createArticles();
    final Map<String, List<Float>> more = scoresMoreLikeThis(indexMore());
    final Map<String, List<Float>> pasta = scoresMoreLikeThis("SEARCH_INDEX('Article[title,body]', 'pasta')");
    assertThat(pasta).containsOnlyKeys("cooking");
    // the precondition of the best-of rule: a title both arms match, with different scoresMoreLikeThis
    assertThat(more).containsKey("cooking");
    assertThat(more.get("cooking").get(0)).isNotEqualTo(pasta.get("cooking").get(0));

    final Map<String, Float> expected = new HashMap<>();
    more.forEach((title, s) -> expected.put(title, s.get(0)));
    pasta.forEach((title, s) -> expected.merge(title, s.get(0), Math::max));

    for (final String where : new String[] { "SEARCH_INDEX('Article[title,body]', 'pasta') OR " + indexMore(),
        indexMore() + " OR SEARCH_INDEX('Article[title,body]', 'pasta')" }) {
      final Map<String, List<Float>> actual = scoresMoreLikeThis(where);
      assertThat(actual.keySet()).as(where).isEqualTo(expected.keySet());
      expected.forEach((title, score) -> assertThat(actual.get(title).get(0)).as(where + " " + title).isEqualTo(score));
      // the similarity of a more-like-this match is the one it has alone, whatever the arm order
      more.forEach((title, s) -> assertThat(actual.get(title).get(1)).as(where + " " + title).isEqualTo(s.get(1)));
    }
  }

  // Regression: #11773
  /** Two more-like-this arms: the second one, not matching, must not reset the similarity the first one gave. */
  @Test
  void aNonMatchingMoreLikeThisArmDoesNotResetTheSimilarity() {
    createArticles();
    final Map<String, List<Float>> alone = scoresMoreLikeThis(indexMore());
    final String theory = database.query("sql", "SELECT @rid AS rid FROM Article WHERE title = 'graph theory'").next()
        .getProperty("rid").toString();
    final String other = "SEARCH_INDEX_MORE('Article[title,body]', [" + theory + "], " + CONFIG + ") = true";
    final Map<String, List<Float>> otherAlone = scoresMoreLikeThis(other);
    // the precondition of the best-of rule: a title both arms match, with different similarities
    assertThat(alone.keySet()).anyMatch(title -> otherAlone.containsKey(title) && !alone.get(title).get(1)
        .equals(otherAlone.get(title).get(1)));

    final Map<String, List<Float>> expected = new HashMap<>();
    expected.putAll(alone);
    otherAlone.forEach((title, s) -> expected.merge(title, s,
        (a, b) -> List.of(Math.max(a.get(0), b.get(0)), Math.max(a.get(1), b.get(1)))));

    assertThat(scoresMoreLikeThis(indexMore() + " OR " + other)).isEqualTo(expected);
    assertThat(scoresMoreLikeThis(other + " OR " + indexMore())).isEqualTo(expected);
  }

  // Regression: #11773
  /**
   * An AND holding a more-like-this arm and a nested OR matched through its plain arm: the OR leaves 0 in {@code $similarity}, and
   * the AND must keep the similarity of its more-like-this arm, as it keeps its score.
   */
  @Test
  void aNestedOrMatchedThroughAPlainArmKeepsTheSimilarityOfTheAnd() {
    createArticles();
    final Map<String, List<Float>> alone = scoresMoreLikeThis(indexMore());
    final String cooking = database.query("sql", "SELECT @rid AS rid FROM Article WHERE title = 'cooking'").next()
        .getProperty("rid").toString();
    final String other = "SEARCH_INDEX_MORE('Article[title,body]', [" + cooking + "], " + CONFIG + ") = true";
    assertThat(scoresMoreLikeThis(other)).doesNotContainKey("graph engine");

    final Map<String, List<Float>> actual = scoresMoreLikeThis("(" + indexMore() + " AND (" + other + " OR title = 'graph engine')) OR " + other);
    assertThat(actual).containsKey("graph engine");
    assertThat(actual.get("graph engine")).isEqualTo(alone.get("graph engine"));
  }

  // Regression: #11773
  @Test
  void anOrderByScoreRanksTheMoreLikeThisMatchesByTheirScore() {
    createArticles();
    final Map<String, List<Float>> alone = scoresMoreLikeThis(indexMore());
    final float best = alone.values().stream().map(s -> s.get(0)).max(Float::compare).orElseThrow();
    try (final ResultSet rs = database.query("sql",
        "SELECT title, $score AS s FROM Article WHERE " + indexMore() + " OR SEARCH_INDEX('Article[title,body]', 'zzzz')"
            + " ORDER BY $score DESC")) {
      assertThat(rs.next().<Number>getProperty("s").floatValue()).isEqualTo(best);
    }
  }

  private RID insertMoreLikeThis(final String title, final String body) {
    return database.newDocument("Article").set("title", title).set("body", body).save().getIdentity();
  }

  /** title -> [score, similarity]; similarity is NaN when the query does not produce one. */
  private Map<String, List<Float>> scoresMoreLikeThis(final String where) {
    final Map<String, List<Float>> result = new HashMap<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT title, $score AS s, $similarity AS sim FROM Article WHERE " + where)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Object sim = row.getProperty("sim");
        result.put(row.getProperty("title"), List.of(row.<Number>getProperty("s").floatValue(),
            sim instanceof Number n ? n.floatValue() : Float.NaN));
      }
    }
    return result;
  }

  /*
   * A negated full-text condition wrote its own {@code $score} (0 on every record the NOT keeps) over the
   * score the positive search had set, so {@code a AND NOT b} answered 0 on every row while {@code a AND b = false} kept the score
   * of {@code a}. A negated more-like-this search reset {@code $similarity} the same way.
   */

  private static final String JAVA   = "SEARCH_INDEX('Doc[t]', 'java') = true";
  private static final String PYTHON = "SEARCH_INDEX('Doc[t]', 'python') = true";

  private void createNegationDocs() {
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

  // Regression: #14930
  @Test
  void aNegatedSearchKeepsTheScoreOfThePositiveOne() {
    createNegationDocs();
    final Map<Integer, Float> expected = scoresByKey("SELECT k, $score AS s FROM Doc WHERE SEARCH_INDEX('Doc[t]', 'java -python') = true");
    assertThat(expected).containsOnlyKeys(1, 2);
    assertThat(expected.values()).allSatisfy(score -> assertThat(score).isGreaterThan(0f));
    assertThat(scoresByKey("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND SEARCH_INDEX('Doc[t]', 'python') = false"))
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
      assertThat(scoresByKey(query)).as(query).isEqualTo(expected);

    final Map<Integer, Float> java = scoresByKey("SELECT k, $score AS s FROM Doc WHERE " + JAVA);
    assertThat(scoresByKey("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT (" + PYTHON + " AND k = 9)")).isEqualTo(java);
  }

  // Regression: #14930
  @Test
  void orderByScoreFollowsThePositiveSearch() {
    createNegationDocs();
    final List<Integer> ascending = new ArrayList<>(
        scoresByKey("SELECT k, $score AS s FROM Doc WHERE SEARCH_INDEX('Doc[t]', 'java -python') = true ORDER BY $score ASC").keySet());
    assertThat(ascending).containsExactly(2, 1);
    assertThat(new ArrayList<>(
        scoresByKey("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT " + PYTHON + " ORDER BY $score ASC").keySet()))
        .isEqualTo(ascending);
    assertThat(new ArrayList<>(
        scoresByKey("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " AND NOT " + PYTHON + " ORDER BY $score DESC").keySet()))
        .containsExactly(1, 2);
  }

  // Regression: #14930
  /** A record matched only through the negation still gets 0, as before. */
  @Test
  void aRecordMatchedOnlyByTheNegationGetsZero() {
    createNegationDocs();
    final Map<Integer, Float> java = scoresByKey("SELECT k, $score AS s FROM Doc WHERE " + JAVA);
    final Map<Integer, Float> expected = new LinkedHashMap<>(java);
    expected.put(3, 0f);
    assertThat(scoresByKey("SELECT k, $score AS s FROM Doc WHERE " + JAVA + " OR NOT " + PYTHON + " ORDER BY k")).isEqualTo(expected);
    assertThat(scoresByKey("SELECT k, $score AS s FROM Doc WHERE NOT " + PYTHON + " ORDER BY k")).isEqualTo(
        Map.of(1, 0f, 2, 0f, 3, 0f));
  }

  // Regression: #14930
  @Test
  void aNegatedMoreLikeThisSearchKeepsTheScoreAndSimilarity() {
    createNegationDocs();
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

  private Map<Integer, Float> scoresByKey(final String query) {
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
