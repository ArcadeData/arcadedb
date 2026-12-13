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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #15398, the {@code $similarity} twin of #14935. {@code RETURN $similarity} in a MATCH read the context
 * variable the last evaluation of a more-like-this {@code where:} left: the last candidate's similarity on every row when the node
 * was prefetched, null when the node was the root of an edge pattern, and the next candidate's when the node was reached by a hop.
 * Every row must carry the similarity its own record matched with, the one SELECT gives it, whatever the plan.
 * <p>
 * Doc 0 is the source of the more-like-this search; Doc 1, 2 and 3 share one, two and three of its terms, so each has its own
 * similarity. Each Doc links to a Tag, two of which match {@code lang} with different scores. The test runs with no other Doc
 * (prefetched) and with 400 more (streamed).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15398MatchSimilarityTest extends TestHelper {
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

    // the alias is bound before the join: its similarity follows every row the join extends
    final String upstream = converging.formatted(", where: (" + docMore + ")", "", "k >= 0", "a.k");
    assertThat(explain(upstream)).contains("+ JOIN d\n");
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
