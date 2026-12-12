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
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code /pattern/} clause with a malformed pattern makes the query fail with {@link FullTextQueryParseException}, the same as
 * any other query that does not parse. It does not match nothing, and it does not silently change the boolean query around it
 * (issue #14673).
 */
class Issue14673FullTextMalformedRegexpTest extends TestHelper {

  @Test
  void aMalformedRegexpClauseIsRefused() {
    createDocuments();

    database.transaction(() -> {
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
          .getIndexByName("Doc[text]")).getIndexesOnBuckets()[0];
      for (final String query : new String[] { "/[a/", "/al(pha/", "alpha -/[a/", "+alpha +/[a/", "alpha OR text:/a{2,1}/" })
        assertThatThrownBy(() -> new FullTextQueryExecutor(ftIndex).search(query, -1)).as(query)
            .isInstanceOf(FullTextQueryParseException.class).hasMessageContaining("regular expression");

      // a well-formed pattern still matches
      assertThat(count(ftIndex, "/alp.a/")).isEqualTo(2);
    });
  }

  @Test
  void aMalformedRegexpClauseIsRefusedBySql() {
    createDocuments();

    for (final String function : new String[] { "SEARCH_INDEX('Doc[text]', :q)", "SEARCH_FIELDS(['text'], :q)" })
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE " + function + " = true", Map.of("q", "alpha -/[a/"))) {
          while (rs.hasNext())
            rs.next();
        }
      }).as(function).satisfies(thrown -> assertThat(causes(thrown)).hasAtLeastOneElementOfType(FullTextQueryParseException.class));
  }

  /**
   * The analyzer folds the literal text of a pattern, as it folds the stored tokens. It must not fold the syntax: lower-cased,
   * {@code \p{L}} does not compile, so a pattern that parses was refused as malformed, and {@code \D} reads {@code \d}, the
   * opposite class.
   */
  @Test
  void aWellFormedRegexpKeepsTheCaseOfItsSyntax() {
    createDocuments();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET id = 3, text = 'Delta 2024'"));

    database.transaction(() -> {
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
          .getIndexByName("Doc[text]")).getIndexesOnBuckets()[0];

      // syntax: the case is kept
      assertThat(count(ftIndex, "/\\p{L}+/")).as("\\p{L}").isEqualTo(3);
      assertThat(count(ftIndex, "/\\P{L}+/")).as("\\P{L}").isEqualTo(1);
      assertThat(count(ftIndex, "/\\p{IsAlphabetic}+/")).as("\\p{IsAlphabetic}").isEqualTo(3);
      assertThat(count(ftIndex, "/\\D+/")).as("\\D").isEqualTo(3);
      assertThat(count(ftIndex, "/\\d+/")).as("\\d").isEqualTo(1);
      assertThat(count(ftIndex, "/\\S+/")).as("\\S").isEqualTo(3);
      assertThat(count(ftIndex, "/\\W+/")).as("\\W").isZero();
      assertThat(count(ftIndex, "/(?<Head>al)pha\\k<Head>{0}/")).as("named group").isEqualTo(2);

      // literal text: folded as the stored tokens are
      assertThat(count(ftIndex, "/ALP.A/")).as("literal").isEqualTo(2);
      assertThat(count(ftIndex, "/[A-Z]+/")).as("character class").isEqualTo(3);
      assertThat(count(ftIndex, "/\\QDELTA\\E/")).as("quotation").isEqualTo(1);
      assertThat(count(ftIndex, "/\\p{L}*LTA/")).as("literal after an escape").isEqualTo(1);
    });

    // by SQL, on the default field and over a list of fields
    for (final String function : new String[] { "SEARCH_INDEX('Doc[text]', :q)", "SEARCH_FIELDS(['text'], :q)" }) {
      assertThat(sqlCount(function, "/\\p{L}+/")).as(function).isEqualTo(3);
      assertThat(sqlCount(function, "/\\D+/")).as(function).isEqualTo(3);
      assertThat(sqlCount(function, "/\\d+/")).as(function).isEqualTo(1);
      assertThat(sqlCount(function, "text:/\\P{L}+/ OR /ALP.A/")).as(function).isEqualTo(3);
    }
  }

  private int sqlCount(final String function, final String query) {
    int found = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE " + function + " = true", Map.of("q", query))) {
      while (rs.hasNext()) {
        rs.next();
        found++;
      }
    }
    return found;
  }

  @Test
  void onlyTheLiteralTextOfARegexpIsFolded() {
    final String[][] cases = {
        // as written, folded
        { "ALP.A", "alp.a" },
        { "[A-Z]+", "[a-z]+" },
        { "\\p{L}+AB", "\\p{L}+ab" },
        { "\\P{Lu}AB", "\\P{Lu}ab" },
        { "\\pLAB", "\\pLab" },
        { "A\\D\\S\\W\\B\\GB", "a\\D\\S\\W\\B\\Gb" },
        { "A\\\\QB", "a\\\\qb" },
        { "\\QAB\\EC\\D", "\\Qab\\Ec\\D" },
        { "\\QAB", "\\Qab" },
        { "\\x{1F600}A\\x4AB\\u004AC\\cAD", "\\x{1F600}a\\x4Ab\\u004Ac\\cAd" },
        { "\\N{LATIN SMALL LETTER A}B", "\\N{LATIN SMALL LETTER A}b" },
        { "(?<Name>A)\\k<Name>B", "(?<Name>a)\\k<Name>b" },
        { "(?U)A(?iU-x:B)(?:C)(?=D)(?<=E)(?<!F)", "(?U)a(?iU-x:b)(?:c)(?=d)(?<=e)(?<!f)" },
        { "AB\\", "ab\\" },
        { "", "" },
        // two escaped backslashes, then a plain Q
        { "\\\\\\\\QAB", "\\\\\\\\qab" },
        // a parenthesis inside a character class opens nothing
        { "[(?I]A", "[(?i]a" },
        { "[](?I]A", "[](?i]a" },
        { "[^](?I]A", "[^](?i]a" },
        { "[A&&[^B]](?I)C", "[a&&[^b]](?I)c" },
        { "[A\\]](?I)B", "[a\\]](?I)b" },
        // a construct the pattern ends in the middle of
        { "A\\x", "a\\x" },
        { "A\\x{1F", "a\\x{1F" },
        { "A\\u00", "a\\u00" },
        { "A\\p", "a\\p" },
        { "A\\p{L", "a\\p{L" },
        { "A\\k<Na", "a\\k<Na" },
        { "A\\N{", "a\\N{" },
        { "A\\c", "a\\c" },
        { "A\\Q", "a\\Q" },
        { "A(?<Na", "a(?<Na" },
        { "A(?", "a(?" },
        { "A(?I", "a(?I" },
        { "A[", "a[" } };
    for (final String[] regexp : cases)
      assertThat(FullTextQueryParsers.foldRegexpLiterals(regexp[0], String::toLowerCase)).as(regexp[0]).isEqualTo(regexp[1]);
  }

  /** Whatever the pattern, a query is answered or refused as a query that does not parse: the scan of the pattern raises nothing. */
  @Test
  void anUnfinishedConstructIsRefusedAsAnyMalformedPattern() {
    createDocuments();

    database.transaction(() -> {
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
          .getIndexByName("Doc[text]")).getIndexesOnBuckets()[0];

      for (final String pattern : new String[] { "A\\x", "A\\x{1F", "A\\u00", "A\\p", "A\\p{L", "A\\k<Na", "A\\N{", "A\\c", "A(?<Na",
          "A(?", "A(?I", "A[", "A\\" })
        assertThatThrownBy(() -> count(ftIndex, "/" + pattern + "/")).as(pattern).isInstanceOf(FullTextQueryParseException.class);

      // well-formed, and matched with their literal text folded
      assertThat(count(ftIndex, "/A\\Q/")).as("an open quotation").isZero();
      assertThat(count(ftIndex, "/ALPH[(?A]/")).as("a parenthesis in a class").isEqualTo(2);
      assertThat(count(ftIndex, "/ALPH[](?A]/")).as("a bracket first in a class").isEqualTo(2);
      assertThat(count(ftIndex, "/(ALPHA|\\\\\\\\QX)/")).as("escaped backslashes before a Q").isEqualTo(2);
    });
  }

  /** An unqualified clause over several fields is expanded into one clause per field, each as written. */
  @Test
  void aRegexpOverSeveralFieldsKeepsTheCaseOfItsSyntax() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");
      database.command("sql", "INSERT INTO Article SET id = 1, title = 'Alpha', body = 'beta 42'");
      database.command("sql", "INSERT INTO Article SET id = 2, title = 'Gamma', body = 'alpha delta'");
      database.command("sql", "INSERT INTO Article SET id = 3, title = '2024', body = '7'");
    });

    assertThat(articles("/ALP.A/")).isEqualTo(2);
    assertThat(articles("/\\p{L}+/")).isEqualTo(2);
    assertThat(articles("/\\D+/")).isEqualTo(2);
    assertThat(articles("/\\d+/")).isEqualTo(2);
    assertThat(articles("title:/\\D+/")).isEqualTo(2);
    assertThat(articles("title:/\\d+/")).isEqualTo(1);
    assertThat(articles("body:/ALP.A/")).isEqualTo(1);

    assertThatThrownBy(() -> articles("alpha -/[a/")).satisfies(
        thrown -> assertThat(causes(thrown)).hasAtLeastOneElementOfType(FullTextQueryParseException.class));
  }

  private int articles(final String query) {
    int found = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM Article WHERE SEARCH_FIELDS(['title', 'body'], :q) = true",
        Map.of("q", query))) {
      while (rs.hasNext()) {
        rs.next();
        found++;
      }
    }
    return found;
  }

  private static int count(final LSMTreeFullTextIndex ftIndex, final String query) {
    final IndexCursor cursor = new FullTextQueryExecutor(ftIndex).search(query, -1);
    int found = 0;
    while (cursor.hasNext()) {
      cursor.next();
      found++;
    }
    return found;
  }

  private void createDocuments() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.text STRING");
      database.command("sql", "CREATE INDEX ON Doc (text) FULL_TEXT");
      database.command("sql", "INSERT INTO Doc SET id = 1, text = 'alpha beta'");
      database.command("sql", "INSERT INTO Doc SET id = 2, text = 'alpha gamma'");
    });
  }

  private static List<Throwable> causes(final Throwable thrown) {
    final List<Throwable> causes = new ArrayList<>();
    for (Throwable cause = thrown; cause != null && !causes.contains(cause); cause = cause.getCause())
      causes.add(cause);
    return causes;
  }
}
