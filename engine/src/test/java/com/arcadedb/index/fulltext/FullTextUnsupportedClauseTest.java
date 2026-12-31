/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14147: a range clause ({@code [a TO d]}, {@code {a TO c}}) and the match-all clause ({@code *:*}) are parsed by Lucene's
 * query parser, and the executor has no way to answer them. They used to be dropped silently, so an AND holding one answered
 * nothing and an exclusion holding one excluded nothing. They are refused now, as a query that cannot be answered, on every search
 * surface (the openCypher procedure, {@code SEARCH_INDEX} and {@code SEARCH_FIELDS}), whatever the similarity of the index.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class FullTextUnsupportedClauseTest extends TestHelper {
  /** The clauses the executor cannot answer, alone and in every position of a larger query. */
  private static final List<String> UNSUPPORTED = List.of("title:[a TO d]", "[a TO d]", "{a TO c}", "[a TO *]", "title:[a TO d]^2",
      "quick AND title:[a TO d]", "quick -title:[a TO c]", "quick OR title:[a TO c]", "(quick OR brown) AND title:{a TO c}",
      "+quick -[a TO c]", "*:*", "quick AND *:*", "*:* -quick", "+*:*", "(*:*)^2");

  /** The same queries without the unsupported clause, which must keep answering what they answered. */
  private static final Map<String, Set<Integer>> ANSWERED = Map.of("quick", Set.of(1, 2, 5), "quick AND brown", Set.of(1, 2, 5),
      "quick -brown", Set.of(), "+quick -fox", Set.of(2, 5), "title:quick", Set.of(1, 2), "quick brown", Set.of(1, 2, 5),
      // a range inside a phrase is a phrase, not a range
      "\"[a TO d]\"", Set.of(), "title:\"a TO d\"", Set.of(), "title:to", Set.of());

  @Override
  protected void beginTest() {
    cypher("UNWIND [[1, 'The quick brown fox', 'jumps over the lazy dog'], [2, 'Quick thinking', 'a brown bear is quick'],"
        + " [3, 'Lazy Sunday', 'the dog sleeps all day'], [4, 'Fox hunting', 'foxes and hounds'],"
        + " [5, 'Brown-eyed girl', 'a quick-witted girl named Brown'], [6, 'Database internals', 'B-tree storage and LSM-tree storage engines']]"
        + " AS d CREATE (:Doc {id: d[0], title: d[1], body: d[2]})");
    cypher("CREATE FULLTEXT INDEX ft FOR (n:Doc) ON EACH [n.title, n.body]");

    database.transaction(() -> {
      for (final String similarity : List.of("BM25", "CLASSIC")) {
        final String type = "Article" + similarity;
        database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 3");
        database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
        database.command("sql", "CREATE PROPERTY " + type + ".title STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
        database.command("sql", "CREATE INDEX ON " + type + " (title, body) FULL_TEXT METADATA {\"similarity\": \"" + similarity + "\"}");
        database.command("sql", "INSERT INTO " + type + " SET id = 1, title = 'The quick brown fox', body = 'jumps over the lazy dog'");
        database.command("sql", "INSERT INTO " + type + " SET id = 2, title = 'Quick thinking', body = 'a brown bear is quick'");
        database.command("sql", "INSERT INTO " + type + " SET id = 3, title = 'Lazy Sunday', body = 'the dog sleeps all day'");
        database.command("sql", "INSERT INTO " + type + " SET id = 5, title = 'Brown-eyed girl', body = 'a quick-witted girl named Brown'");
      }
    });
  }

  // Regression: #14147
  @Test
  void theCypherProcedureRefusesTheClausesItCannotAnswer() {
    for (final String query : UNSUPPORTED)
      assertRefused(() -> queryNodes(query), query);
  }

  // Regression: #14147
  @Test
  void theCypherProcedureStillAnswersTheQueriesWithoutThem() {
    for (final Map.Entry<String, Set<Integer>> answer : ANSWERED.entrySet())
      assertThat(queryNodes(answer.getKey())).as(answer.getKey()).isEqualTo(answer.getValue());
  }

  // Regression: #14147
  @Test
  void searchIndexRefusesThemWhateverTheSimilarity() {
    for (final String similarity : List.of("BM25", "CLASSIC")) {
      final String type = "Article" + similarity;
      for (final String query : UNSUPPORTED)
        assertRefused(() -> ids("SELECT id FROM " + type + " WHERE SEARCH_INDEX('" + type + "[title,body]', :q) = true", query),
            similarity + " " + query);
      assertThat(ids("SELECT id FROM " + type + " WHERE SEARCH_INDEX('" + type + "[title,body]', :q) = true", "quick AND brown"))
          .as(similarity).isEqualTo(Set.of(1, 2, 5));
    }
  }

  // Regression: #14147
  @Test
  void searchFieldsRefusesThem() {
    for (final String query : UNSUPPORTED)
      assertRefused(() -> ids("SELECT id FROM ArticleBM25 WHERE SEARCH_FIELDS(['title'], :q) = true", query), query);
    assertThat(ids("SELECT id FROM ArticleBM25 WHERE SEARCH_FIELDS(['title'], :q) = true", "quick")).isEqualTo(Set.of(1, 2));
  }

  // Regression: #14147
  @Test
  void theRefusalNamesTheClauseAndNotTheQuery() {
    assertThatThrownBy(() -> queryNodes("quick AND title:[a TO d]")).satisfies(thrown -> assertThat(causeMessages(thrown))
        .anySatisfy(message -> assertThat(message).contains("range").doesNotContain("quick")));
    assertThatThrownBy(() -> queryNodes("quick AND *:*")).satisfies(thrown -> assertThat(causeMessages(thrown))
        .anySatisfy(message -> assertThat(message).contains("*:*").doesNotContain("quick")));
  }

  private Set<Integer> queryNodes(final String query) {
    return ids("CALL db.index.fulltext.queryNodes('ft', $q) YIELD node RETURN node.id AS id", "opencypher", query);
  }

  private Set<Integer> ids(final String sql, final String query) {
    return ids(sql, "sql", query);
  }

  private Set<Integer> ids(final String statement, final String language, final String query) {
    final Set<Integer> ids = new TreeSet<>();
    try (final ResultSet rs = database.query(language, statement, Map.of("q", query))) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private void cypher(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  private static void assertRefused(final Runnable search, final String what) {
    assertThatThrownBy(search::run).as(what).satisfies(thrown -> {
      Throwable cause = thrown;
      while (cause != null && !(cause instanceof FullTextQueryParseException))
        cause = cause.getCause() == cause ? null : cause.getCause();
      assertThat(cause).as("a query that cannot be answered: %s", thrown).isNotNull();
    });
  }

  private static List<String> causeMessages(final Throwable thrown) {
    final List<String> messages = new ArrayList<>();
    for (Throwable cause = thrown; cause != null; cause = cause.getCause() == cause ? null : cause.getCause())
      if (cause instanceof FullTextQueryParseException && cause.getMessage() != null)
        messages.add(cause.getMessage());
    return messages;
  }
}
