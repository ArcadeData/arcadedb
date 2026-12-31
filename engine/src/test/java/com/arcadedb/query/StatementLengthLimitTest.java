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
package com.arcadedb.query;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The maximum length of a SQL or openCypher statement ({@link GlobalConfiguration#QUERY_MAX_STATEMENT_LENGTH}).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class StatementLengthLimitTest extends TestHelper {
  private static final String KEY = "arcadedb.queryMaxStatementLength";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Article").createProperty("a", Type.INTEGER);
      database.newVertex("Article").set("a", 1).save();
    });
  }

  @Test
  void theDefaultFollowsTheHeap() {
    assertThat(GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH.getKey()).isEqualTo(KEY);
    assertThat(database.getConfiguration().getValueAsLong(GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH)).isEqualTo(
        Runtime.getRuntime().maxMemory() / 2048);
  }

  @Test
  void everyLanguageRefusesALongerStatement() {
    limit(1000);
    for (final String language : List.of("sql", "sqlscript", "opencypher", "cypher")) {
      final String statement = language.startsWith("sql") ? "SELECT a FROM Article" : "MATCH (n:Article) RETURN n.a AS a";
      try (final ResultSet rs = database.command(language, padded(statement, 1000))) {
        assertThat(rs.next().<Integer>getProperty("a")).as(language).isEqualTo(1);
      }

      final String longer = padded(statement, 1001);
      assertRefused(language + " command", () -> database.command(language, longer).close());
      assertRefused(language + " command with a map", () -> database.command(language, longer, Map.of()).close());
      assertRefused(language + " command with values", () -> database.command(language, longer, new ContextConfiguration()).close());
      assertRefused(language + " analyze", () -> database.getQueryEngine(language).analyze(longer));
      assertRefused(language + " DDL classification", () -> database.getQueryEngine(language).classifyDDL(longer));
      if (!"sqlscript".equals(language)) {
        assertRefused(language + " query", () -> database.query(language, longer).close());
        assertRefused(language + " EXPLAIN", () -> database.query(language, "EXPLAIN " + longer).close());
        assertRefused(language + " PROFILE", () -> database.command(language, "PROFILE " + longer).close());
      }
    }
  }

  @Test
  void theTextIsNotReadBeforeItIsRefused() {
    limit(1000);
    // neither text can be lexed: reading it would report another error
    assertRefused("sql", () -> database.query("sql", "SELECT '" + "x".repeat(1000)).close());
    assertRefused("sqlscript", () -> database.command("sqlscript", "SELECT '" + "x".repeat(1000)).close());
    assertRefused("opencypher", () -> database.query("opencypher", "RETURN '" + "x".repeat(1000)).close());
  }

  /** The commands the engine answers itself, with a tail it parses on its own. */
  @Test
  void theShowCommandsAreHeldToTheLimit() {
    limit(1000);
    for (final String command : List.of("SHOW INDEXES", "SHOW FUNCTIONS YIELD name", "SHOW TRANSACTIONS", "SHOW CURRENT USER"))
      assertRefused(command, () -> database.command("opencypher", padded(command, 1001)).close());
  }

  @Test
  void theRefusalIsAParsingErrorOfItsLanguage() {
    limit(1000);
    assertThatThrownBy(() -> database.query("sql", padded("SELECT 1", 1001))).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("1001").hasMessageContaining("1000");
    assertThatThrownBy(() -> database.query("opencypher", padded("RETURN 1", 1001))).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("1001").hasMessageContaining("1000");
    // the text itself is not repeated in what is logged
    assertThatThrownBy(() -> database.command("sqlscript", padded("SELECT 1", 100_000))).satisfies(
        e -> assertThat(e.toString().length()).isLessThan(1000));
  }

  @Test
  void theTextOfAConditionEvaluatedAtRunTimeIsHeldToTheLimit() {
    limit(1000);
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT eval(:text) AS v FROM Article", Map.of("text", padded("a = 1", 1001)))) {
        rs.next();
      }
    }).hasStackTraceContaining(KEY);
    assertRefused("expression", () -> new SQLAntlrParser(database).parseExpression(padded("1", 1001)));
  }

  @Test
  void zeroOrANegativeValueDisablesTheLimit() {
    for (final long disabled : new long[] { 0, -1 }) {
      limit(1000);
      final String longer = padded("SELECT a FROM Article", 5000);
      assertRefused("before", () -> database.query("sql", longer).close());
      limit(disabled);
      try (final ResultSet rs = database.query("sql", longer)) {
        assertThat(rs.next().<Integer>getProperty("a")).isEqualTo(1);
      }
    }
  }

  /** A statement parsed under a higher limit is not served from the cache once the limit is lowered. */
  @Test
  void loweringTheLimitReachesTheCachedStatements() {
    final String sql = padded("SELECT a FROM Article", 3000);
    final String cypher = padded("MATCH (n:Article) RETURN n.a", 3000);
    database.query("sql", sql).close();
    database.query("opencypher", cypher).close();
    limit(1000);
    assertRefused("sql", () -> database.query("sql", sql).close());
    assertRefused("opencypher", () -> database.query("opencypher", cypher).close());
  }

  /** The texts of one shape share a statement: a longer one is refused all the same. */
  @Test
  void aLongerTextOfACachedShapeIsRefused() {
    limit(1000);
    for (final String value : List.of("x", "y", "z")) {
      database.query("sql", "SELECT FROM Article WHERE a.asString() = '" + value + "'").close();
      database.query("opencypher", "MATCH (n:Article) WHERE n.b = '" + value + "' RETURN n").close();
    }
    final String value = "v".repeat(2000);
    assertRefused("sql", () -> database.query("sql", "SELECT FROM Article WHERE a.asString() = '" + value + "'").close());
    assertRefused("opencypher", () -> database.query("opencypher", "MATCH (n:Article) WHERE n.b = '" + value + "' RETURN n").close());
  }

  /** What the database holds already works whatever its length, before and after the schema is read again. */
  @Test
  void theDefinitionsTheDatabaseHoldsAreNotRefused() {
    final Schema schema = database.getSchema();
    schema.createDocumentType("Log");
    database.command("sql", "DEFINE FUNCTION f.one \"" + padded("SELECT 1 AS v", 3000) + "\" LANGUAGE sql").close();
    database.command("sql", "DEFINE FUNCTION g.two \"" + padded("RETURN 2 AS v", 3000) + "\" LANGUAGE opencypher").close();
    database.command("sql", "CREATE TRIGGER logged AFTER CREATE ON TYPE Article EXECUTE SQL '" + padded("INSERT INTO Log SET n = 1", 3000)
        + "'").close();
    database.command("sql", "CREATE PROPERTY Article.d INTEGER (default " + "(".repeat(5) + "1" + " + 1".repeat(700) + ")".repeat(5) + ")")
        .close();
    schema.buildMaterializedView().withName("Articles")
        .withQuery("SELECT a FROM Article WHERE a IN [" + "1, ".repeat(1000) + "1]").create();

    limit(1000);
    assertDefinitionsWork(2);
    reopenDatabase();
    assertThat(database.getConfiguration().getValueAsLong(GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH)).isEqualTo(1000);
    assertDefinitionsWork(3);

    // and the limit still holds for the statements of the callers
    assertRefused("sql", () -> database.query("sql", padded("SELECT a FROM Article", 1001)).close());
  }

  private void assertDefinitionsWork(final int articles) {
    try (final ResultSet rs = database.query("sql", "SELECT `f.one`() AS one, `g.two`() AS two")) {
      final var row = rs.next();
      assertThat(row.<Number>getProperty("one").intValue()).isEqualTo(1);
      assertThat(row.<Number>getProperty("two").intValue()).isEqualTo(2);
    }
    database.transaction(() -> database.newVertex("Article").set("a", 1).save());
    assertThat(database.countType("Log", false)).isEqualTo(articles - 1);
    try (final ResultSet rs = database.query("sql", "SELECT d FROM Article WHERE d IS NOT NULL")) {
      assertThat(rs.next().<Integer>getProperty("d")).isEqualTo(701);
    }
    database.getSchema().getMaterializedView("Articles").refresh();
    assertThat(database.countType("Articles", false)).isEqualTo(articles);
  }

  @Test
  void whatIsAllowedEndsWithItsScope() {
    limit(1000);
    final String longer = padded("SELECT a FROM Article", 2000);
    StatementLengthLimit.query(database, "sql", longer, null).close();
    ((DatabaseInternal) database).getStatementCache().clear();
    assertRefused("after", () -> database.query("sql", longer).close());
    assertThatThrownBy(() -> StatementLengthLimit.allowing(longer, () -> database.query("sql", padded("SELECT 1", 2001)))).hasMessageContaining(
        KEY);
    assertRefused("after a failure", () -> database.query("sql", longer).close());
  }

  private void limit(final long characters) {
    database.command("sql", "ALTER DATABASE `" + KEY + "` " + characters).close();
  }

  private static void assertRefused(final String what, final Runnable statement) {
    assertThatThrownBy(statement::run).as(what).isInstanceOf(CommandParsingException.class).hasMessageContaining(KEY);
  }

  /** The statement padded with a trailing comment to exactly {@code length} characters. */
  private static String padded(final String statement, final int length) {
    return statement + " /*" + "x".repeat(length - statement.length() - 5) + "*/";
  }
}
