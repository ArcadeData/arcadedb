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
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * LIKE documents {@code \%} and {@code \?} as the way to match a percent and a question mark themselves. In a quoted SQL literal
 * the lexer resolved the escape of the question mark before the operator saw it, so {@code 'a\?c'} reached LIKE as {@code a?c}, in
 * which the question mark is the wildcard for any one character (a bound parameter and {@code '\%'} kept the backslash).
 */
class SqlLikeQuestionMarkEscapeTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Item").createProperty("s", Type.STRING);
    database.transaction(() -> {
      for (final String s : new String[] { "a?c", "abc", "a%c", "a\\c", "a??c" })
        database.newDocument("Item").set("s", s).save();
    });
  }

  @Test
  void aBackslashedQuestionMarkInALiteralIsTheQuestionMarkItself() {
    assertThat(match("s LIKE 'a\\?c'")).containsExactly("a?c");
    assertThat(match("s LIKE 'a\\?\\?c'")).containsExactly("a??c");
    assertThat(match("s LIKE 'a\\%c'")).containsExactly("a%c");
    assertThat(match("s ILIKE 'A\\?C'")).containsExactly("a?c");
    assertThat(match("s NOT LIKE 'a\\?c'")).containsExactlyInAnyOrder("abc", "a%c", "a\\c", "a??c");
    // the unescaped wildcard still stands for any one character
    assertThat(match("s LIKE 'a?c'")).containsExactlyInAnyOrder("a?c", "abc", "a%c", "a\\c");
  }

  @Test
  void theLiteralAndTheBoundParameterAgree() {
    for (final String pattern : new String[] { "a\\?c", "a\\%c", "a?c", "a\\?\\?c" })
      assertThat(match("s LIKE '" + pattern + "'")).as(pattern).isEqualTo(matchWithParameter(pattern));
  }

  @Test
  void theAnswerIsTheSameWithAnIndexOnTheProperty() {
    database.command("sql", "CREATE INDEX ON Item (s) NOTUNIQUE").close();
    assertThat(match("s LIKE 'a\\?c'")).containsExactly("a?c");
    assertThat(match("s LIKE 'a\\?%'")).containsExactlyInAnyOrder("a?c", "a??c");
  }

  @Test
  void aConstantLikeAlsoReadsTheEscape() {
    try (final ResultSet rs = database.query("sql", "SELECT ('abc' LIKE 'a\\?c') AS hit, ('a?c' LIKE 'a\\?c') AS escaped")) {
      final Result row = rs.next();
      assertThat((Boolean) row.getProperty("hit")).isFalse();
      assertThat((Boolean) row.getProperty("escaped")).isTrue();
    }
  }

  @Test
  void anEscapedBackslashBeforeTheQuestionMarkIsStillTheEscapedQuestionMark() {
    // SQL TEXT 'a\\?c': THE LEXER RESOLVES \\ TO ONE BACKSLASH, SO THE PATTERN IS a\?c, THE ONE THE PARAMETER a\?c HOLDS
    assertThat(match("s LIKE 'a\\\\?c'")).containsExactly("a?c");
    assertThat(match("s LIKE 'a\\\\?c'")).isEqualTo(matchWithParameter("a\\?c"));
    assertThat(match("s LIKE 'a\\\\%c'")).containsExactly("a%c");
    // AN ESCAPED BACKSLASH BEFORE ANYTHING ELSE IS THE BACKSLASH ITSELF
    assertThat(match("s LIKE 'a\\\\c'")).containsExactly("a\\c");
  }

  @Test
  void theBackslashIsKeptInEveryQuotedLiteralAsTheOneOfThePercentIs() {
    // THE LEXER DOES NOT KNOW WHICH LITERAL IS A LIKE PATTERN: \? IS KEPT AS WRITTEN IN ANY OF THEM, AS \% ALWAYS WAS
    try (final ResultSet rs = database.query("sql", "SELECT 'a\\?b' AS question, 'a\\%b' AS percent, 'a?b' AS plain")) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("question")).isEqualTo("a\\?b");
      assertThat(row.<String>getProperty("percent")).isEqualTo("a\\%b");
      assertThat(row.<String>getProperty("plain")).isEqualTo("a?b");
    }
    // IN A REGULAR EXPRESSION THE KEPT BACKSLASH IS THE ESCAPE OF THE QUANTIFIER, SO \? IS A QUESTION MARK THERE TOO
    assertThat(match("s MATCHES 'a\\?c'")).containsExactly("a?c");
  }

  private List<String> match(final String condition) {
    final List<String> found = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT s FROM Item WHERE " + condition + " ORDER BY s")) {
      while (rs.hasNext())
        found.add(rs.next().getProperty("s"));
    }
    return found;
  }

  private List<String> matchWithParameter(final String pattern) {
    final List<String> found = new ArrayList<>();
    // the parameter holds the pattern after the lexer would have resolved the escapes it keeps: the text between the quotes
    try (final ResultSet rs = database.query("sql", "SELECT s FROM Item WHERE s LIKE :p ORDER BY s", Map.of("p", pattern))) {
      while (rs.hasNext())
        found.add(rs.next().getProperty("s"));
    }
    return found;
  }
}
