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
package com.arcadedb.postgres;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.utility.StallAwareStopwatch;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The literals of a Cypher, Gremlin or MongoDB-language statement carry PostgreSQL's value to the lexer of that language. The
 * values are decoded by the engines themselves.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PostgresLanguageLiteralsTest extends TestHelper {
  /** What a value is made of: everything that quotes, escapes or opens a token in one of the languages. */
  private static final String[] PIECES = { "'", "\\", "\"", "`", "$", "{", "}", "/", "*", "#", ";", "-", "\n", "\r", "\t", "\u0001", "n",
      "u0027", "E", "1" };

  private static final int CHUNK = 150;

  private enum Form {
    /** {@code '...'} with standard_conforming_strings on: only the quote is doubled. */
    CONFORMING(true, v -> "'" + v.replace("'", "''") + "'"),
    /** {@code '...'} with the setting off: the backslash is doubled too. */
    ESCAPED(false, v -> "'" + v.replace("\\", "\\\\").replace("'", "''") + "'"),
    /** {@code E'...'}, whatever the setting is. */
    ESCAPE_STRING(true, v -> " E'" + v.replace("\\", "\\\\").replace("'", "''").replace("\n", "\\n") + "'"),
    ESCAPE_STRING_BACKSLASH_QUOTE(false, v -> "E'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'");

    private final boolean                  conforming;
    private final Function<String, String> quote;

    Form(final boolean conforming, final Function<String, String> quote) {
      this.conforming = conforming;
      this.quote = quote;
    }
  }

  @Test
  void everyValueReachesCypherAsItIs() {
    assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", "RETURN 1 AS `a``b'`, 'c''d' AS v", true))
        .isEqualTo("RETURN 1 AS `a``b'`, 'c\\'d' AS v");
    roundTrip("cypher", literals -> "RETURN [" + literals + "] AS v", "v");
    roundTrip("opencypher", literals -> "MATCH (a)--(b) RETURN 1 AS v UNION ALL /* it's */ // don't\n WITH \"o'\\\"\" AS `it's` RETURN ["
        + literals + "] AS v", "v");
  }

  @Test
  void everyValueReachesGremlinAsItIs() {
    roundTrip("gremlin", literals -> "g.inject([" + literals + "]) // it's a comment", "result");
    roundTrip("gremlin", literals -> "g.inject(\"o'\\\"'\") // don't\n .constant([" + literals + "])", "result");
  }

  @Test
  void everyValueReachesGroovyAsItIs() {
    database.getConfiguration().setValue(GlobalConfiguration.GREMLIN_ENGINE, "groovy");
    roundTrip("gremlin", literals -> "/* it's */ def r = /it's \\/ ${1 + 1}/; def s = \"\"\"a \"'\" ${r}\"\"\"; def h = s.length() / 2\n"
        + "g.inject([" + literals + "]) // it's", "result");
  }

  /** gremlin-lang has no block comment, slashy or dollar-slashy string: it refuses them, it does not read their quotes otherwise. */
  @Test
  void theTokensOnlyGroovyHasAreRefusedByTheOtherGremlinLexer() {
    for (final String text : new String[] { "g.inject(1) /* it's */.constant('a')", "g.inject(/it's/, 'a')", "g.inject('a'); /it's/" })
      assertThatThrownBy(() -> database.command("gremlin", PostgresLanguageLiterals.toEngineLiterals("gremlin", text, true)).next())
          .as(text).isInstanceOf(CommandParsingException.class);
  }

  @Test
  void everyValueReachesTheMongoLanguageAsItIs() {
    for (final Form form : Form.values())
      for (final String value : values()) {
        final String text = "{ // it's\n a: \"o'\\\"\", 'k': " + form.quote.apply(value) + ", # don't\n b: 1 }";
        final JSONObject json = new JSONObject(PostgresLanguageLiterals.toEngineLiterals("mongo", text, form.conforming));
        assertThat(json.keySet()).as(text).containsExactlyInAnyOrder("a", "k", "b");
        assertThat(json.getString("k")).as(text).isEqualTo(value);
      }
  }

  @Test
  void theEndOfAStatementAndOfACopiedQueryIsTheOneTheTranslationReads() {
    for (final Form form : Form.values())
      for (final String value : values()) {
        final String literal = form.quote.apply(value);
        for (final String language : new String[] { "cypher", "gremlin", "mongo" }) {
          final String statement = " {" + language + "}[\"it's;)\", " + literal + ", (1)] // it's;";
          final String text = "SELECT 1;" + statement + "\n;SELECT 2";
          assertThat(PostgresQuotedIdentifierRewriter.splitStatements(text, form.conforming, true)).as(text)
              .containsExactly("SELECT 1", statement + "\n", "SELECT 2");

          final String query = "f(\"it's)\", " + literal + ") // it's )\n";
          if (!"mongo".equals(language))
            assertThat(PostgresCopyStatement.parse("COPY (" + query + ") TO STDOUT", language, form.conforming).getQuery()).as(query)
                .isEqualTo(query.trim());
        }
      }
  }

  @Test
  void aStatementWithoutASingleQuoteIsNotTouched() {
    for (final String language : new String[] { "cypher", "gremlin", "mongo" })
      for (final String text : new String[] { "MATCH (n) WHERE n.name = \"a\\nb\" RETURN n", "g.V().filter{ it =~ /x/ }", "$/a/$", "\"open" })
        assertThat(PostgresLanguageLiterals.toEngineLiterals(language, text, true)).isSameAs(text);
    assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", null, true)).isNull();
    assertThat(PostgresLanguageLiterals.toEngineLiterals("graphql", "{ a(b: \"it's\\n\") }", true)).isEqualTo("{ a(b: \"it's\\n\") }");
  }

  @Test
  void aStatementWithoutABackslashOrADoubledQuoteReadsAsBefore() {
    for (final String text : new String[] { "MATCH (n:`it's`)-[:R]->(m)--(k) WHERE n.e = 'x' AND n.name IN ['a', \"b'c\"] RETURN n.age / 2, 'z'",
        "MATCH (n {name: 'x'}) // it's\nRETURN $p, n.a - -1", "MATCH (n) WHERE n.name = $e RETURN 'e', {e: 'e'}" })
      assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", text, true)).isEqualTo(text);
    for (final String text : new String[] { "g.V().has('name', 'x').values(\"it's\")", "g.V().filter{ it.get() =~ /it's/ }.has('a', 'b')",
        "def a = b / 2; g.V().has('x', \"${a} 'q'\").has('y', (a) / 3)" })
      assertThat(PostgresLanguageLiterals.toEngineLiterals("gremlin", text, true)).isEqualTo(text);
  }

  @Test
  void theEOfAnEscapeStringIsConsumedAndTheOneOfAWordIsNot() {
    assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", "RETURN E'a\\tb\\x41\\u0042', e'\\''", true)).isEqualTo(
        "RETURN  'a\tbAB',  '\\''");
    assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", "MATCH (n) WHERE'x' = n.name RETURN CASE'y' WHEN 1 THEN 2 END", true))
        .isEqualTo("MATCH (n) WHERE'x' = n.name RETURN CASE'y' WHEN 1 THEN 2 END");
    // the literal is not joined to the one before it
    assertThat(PostgresLanguageLiterals.toEngineLiterals("gremlin", "f(''E'a')", true)).isEqualTo("f('' 'a')");
  }

  @Test
  void aBackslashOfAPlainLiteralIsAnOrdinaryCharacter() {
    assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", "RETURN 'a\\nb'", true)).isEqualTo("RETURN 'a\\\\nb'");
    assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", "RETURN 'a\\nb'", false)).isEqualTo("RETURN 'a\\nb'");
    assertThat(PostgresLanguageLiterals.toEngineLiterals("cypher", "RETURN E'a\\nb'", true)).isEqualTo("RETURN  'a\\nb'");
  }

  @Test
  void aDollarSlashyStringIsOneToken() {
    database.getConfiguration().setValue(GlobalConfiguration.GREMLIN_ENGINE, "groovy");
    for (final String body : new String[] { "a;b", "a)b", "$$;", "$/$;)", "$/$", "$$ $/$", "/ /; \\", "\"", "}" }) {
      final String query = "g.inject($/" + body + "/$)";
      assertThat(gremlin(query)).isEqualTo(body.replace("$$", "$").replace("$/", "/"));
      assertThat(PostgresQuotedIdentifierRewriter.splitStatements("{gremlin}" + query + "; SELECT 1", true, true))
          .containsExactly("{gremlin}" + query, " SELECT 1");
      assertThat(PostgresCopyStatement.parse("COPY (" + query + ") TO STDOUT", "gremlin", true).getQuery()).isEqualTo(query);
      assertThat(PostgresLanguageLiterals.toEngineLiterals("gremlin", "g.inject('a''b', $/" + body + "/$)", true))
          .isEqualTo("g.inject('a\\'b', $/" + body + "/$)");
    }
    assertThatThrownBy(() -> PostgresQuotedIdentifierRewriter.splitStatements("{gremlin}g.inject($/a); SELECT 1", true, true))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("unterminated");
  }

  @Test
  void theFirstLineOfAGroovyScriptMayBeAComment() {
    database.getConfiguration().setValue(GlobalConfiguration.GREMLIN_ENGINE, "groovy");
    final String script = "#! don't; (read\ng.inject('a''b')";
    assertThat(gremlin(PostgresLanguageLiterals.toEngineLiterals("gremlin", script, true))).isEqualTo("a'b");
    assertThat(PostgresLanguageLiterals.toEngineLiterals("gremlin", script, true)).isEqualTo("#! don't; (read\ng.inject('a\\'b')");
    assertThat(PostgresQuotedIdentifierRewriter.splitStatements("{gremlin}" + script + "; SELECT 1", true, true))
        .containsExactly("{gremlin}" + script, " SELECT 1");
  }

  /** Each of these tokens asks whether a quote follows: the answer must not cost a read of the rest of the text every time. */
  @Test
  void manyUnclearTokensAreReadInOnePass() {
    final StallAwareStopwatch pass = StallAwareStopwatch.start();
    for (final String unclear : new String[] { "a\n/ 2;", "$/ x /$ ", "\"${{}\" " }) {
      final String text = "g.inject('x'); " + unclear.repeat(400_000);
      assertThat(PostgresLanguageLiterals.toEngineLiterals("gremlin", text, true)).isEqualTo(text);
    }
    assertThat(PostgresQuotedIdentifierRewriter.splitStatements("SELECT 'x';" + "{gremlin}a\n/ 2;".repeat(200_000), true, true))
        .hasSize(200_001);
    pass.assertStayedUnder(10_000, "the cost of a text is proportional to its length");
  }

  @Test
  void aTextWhoseTokensCannotBeToldIsRefused() {
    for (final String text : new String[] { "RETURN 'it\\'s'", "RETURN \"open, 'a'", "RETURN `open, 'a'", "RETURN 1 /* open 'a'" })
      assertThatThrownBy(() -> PostgresLanguageLiterals.toEngineLiterals("cypher", text, true)).as(text)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("unterminated");
    for (final String text : new String[] { "$/it/$ + 'a'", "\"${ x('a') }\"", "\"${\" + 'a'", "a\n/ 2 + 'a'", "return / 2 + 'a'",
        "a++ / 2 + 'a'", "\"\"\"a\"\"\"\" + 'a'" })
      assertThatThrownBy(() -> PostgresLanguageLiterals.toEngineLiterals("gremlin", text, true)).as(text)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("on this protocol");
    assertThatThrownBy(() -> PostgresLanguageLiterals.toEngineLiterals("mongo", "{ a: it's, b: 'x' }", true))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("on this protocol");
  }

  private Object gremlin(final String text) {
    try (final ResultSet result = database.command("gremlin", text)) {
      return result.next().getProperty("result");
    }
  }

  private void roundTrip(final String language, final Function<String, String> statement, final String column) {
    final List<String> values = values();
    for (final Form form : Form.values())
      for (int from = 0; from < values.size(); from += CHUNK) {
        final List<String> chunk = values.subList(from, Math.min(from + CHUNK, values.size()));
        final String text = statement.apply(String.join(",", chunk.stream().map(form.quote).toList()));
        final String engineText = PostgresLanguageLiterals.toEngineLiterals(language, text, form.conforming);
        try (final ResultSet result = database.command(language, engineText)) {
          assertThat(result.next().<List<Object>>getProperty(column)).as("%s %s", language, form).isEqualTo(chunk);
          assertThat(result.hasNext()).isFalse();
        }
      }
  }

  /** Every combination of up to two pieces, those of three that hold a quote or a backslash first, and a few longer ones. */
  private static List<String> values() {
    final List<String> values = new ArrayList<>(List.of("", "\\' //", "x\\' y //", "'''\"\"\"", "\\u0027 //", "\\\\u0027",
        "C:\\dir\\", "*/ '", "') TO STDOUT; //", "caf\u00e9 \ud83d\ude00"));
    for (final String a : PIECES) {
      values.add(a);
      for (final String b : PIECES) {
        values.add(a + b);
        for (final String c : PIECES) {
          values.add("\\" + a + b + c);
          values.add("'" + a + b + c);
        }
      }
    }
    return values;
  }
}
