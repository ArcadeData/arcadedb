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

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.query.sql.SQLQueryEngine;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #15765: the engine records, on the failure of a statement that did not compile, the text it was given, so a server that
 * conceals the engine's messages in production mode can tell the refusal of the text the client sent (which names nothing but
 * that text) from a failure raised while a statement runs (which can quote what it read), whatever the class of the exception.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15765CompileRefusalTest extends TestHelper {
  private static final String STORED_SECRET = "stored-secret-15765";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Doc15765");
      // a statement kept as data, and a crs that no srid agrees with: values a statement reads and then refuses
      database.newVertex("Doc15765").set("statement", "MATCH (" + STORED_SECRET + " RETURN 1", "crs", STORED_SECRET).save();
    });
  }

  @Test
  void aCypherSyntaxErrorNamesTheStatementItRefused() {
    assertRefused("opencypher", "MATCH (n RETURN n");
  }

  @Test
  void anUnknownCypherFunctionNamesTheStatementItRefused() {
    assertRefused("opencypher", "RETURN 1 + nosuchfn(2)");
  }

  @Test
  void anUndefinedVariableNamesTheStatementItRefused() {
    assertRefused("opencypher", "MATCH (n) RETURN m");
  }

  @Test
  void anUnknownProcedureNamesTheStatementItRefused() {
    final String text = "CALL no.such.proc()";

    assertThat(failureOf("opencypher", text, false)).isInstanceOf(UnknownProcedureException.class)
        .satisfies(e -> assertThat(((ArcadeDBException) e).isCompiledFrom(text)).isTrue());
    assertThat(failureOf("opencypher", text, true)).isInstanceOf(UnknownProcedureException.class)
        .satisfies(e -> assertThat(((ArcadeDBException) e).isCompiledFrom(text)).isTrue());
  }

  /** The engine strips the comments and the EXPLAIN in front of the statement before it parses: the text remembered is the caller's. */
  @Test
  void theTextIsTheOneTheCallerSentNotTheOneTheParserSaw() {
    assertRefused("opencypher", "// look here\nEXPLAIN MATCH (n RETURN n");
    assertRefused("opencypher", "PROFILE MATCH (n) RETURN m");
  }

  @Test
  void analyzingARefusedStatementNamesItToo() {
    final String text = "MATCH (n) RETURN m";

    final Throwable failure = catchThrowable(() -> database.getQueryEngine("opencypher").analyze(text));

    assertThat(failure).isInstanceOf(ArcadeDBException.class);
    assertThat(((ArcadeDBException) failure).isCompiledFrom(text)).isTrue();
  }

  @Test
  void aSqlSyntaxErrorNamesTheStatementItRefused() {
    assertRefused("sql", "SELECT FROM V wher x");
  }

  /** Issue #15774: a surface that prepares a statement ahead of its execution (the PostgreSQL wire, at Parse) parses it here. */
  @Test
  void aSqlSyntaxErrorOfAStatementThatIsOnlyParsedNamesTheStatementItRefused() {
    final String text = "SELECT FROM V wher x";

    final Throwable failure = catchThrowable(
        () -> ((SQLQueryEngine) database.getQueryEngine("sql")).parse(text, (DatabaseInternal) database));

    assertThat(failure).isInstanceOf(CommandParsingException.class);
    assertThat(((ArcadeDBException) failure).isCompiledFrom(text)).isTrue();
  }

  @Test
  void aSqlScriptThatDoesNotParseNamesTheScriptItRefused() {
    final String script = "LET a = 1;\nSELECT FROM ) V;";

    final Throwable failure = catchThrowable(() -> database.command("sqlscript", script).close());

    assertThat(failure).isInstanceOf(CommandParsingException.class);
    assertThat(((ArcadeDBException) failure).isCompiledFrom(script)).isTrue();
  }

  /** A failure of a statement that parsed is no refusal of its text, whatever its class: point() quotes the value it read. */
  @Test
  void aFailureWhileTheStatementRunsIsNotMarked() {
    final String text = "MATCH (d:Doc15765) RETURN point({x: 1, y: 2, crs: d.crs, srid: 7203})";

    final Throwable failure = catchThrowable(() -> drain("opencypher", text));

    assertThat(failure).isInstanceOf(CommandParsingException.class).hasMessageContaining(STORED_SECRET);
    assertThat(((ArcadeDBException) failure).getCompiledStatement()).isNull();
  }

  @Test
  void aMissingTypeIsNoRefusalOfTheText() {
    final Throwable failure = catchThrowable(() -> drain("sql", "SELECT FROM NoSuchType15765"));

    assertThat(failure).isInstanceOf(SchemaException.class);
    assertThat(((ArcadeDBException) failure).getCompiledStatement()).isNull();
  }

  /**
   * A statement a procedure compiles from a value names that value in its refusal, and it is not the text of the call: the
   * refusal is marked with the statement the engine was given for it.
   */
  @Test
  void aStatementCompiledFromAValueNamesItselfAndNotTheOuterStatement() {
    final String outer = "MATCH (d:Doc15765) CALL apoc.cypher.run(d.statement, {}) YIELD value RETURN value";

    final Throwable failure = catchThrowable(() -> drain("opencypher", outer));

    final CommandParsingException refusal = CauseChain.find(failure, CommandParsingException.class);
    assertThat(refusal).isNotNull();
    assertThat(refusal.getCompiledStatement()).isEqualTo("MATCH (" + STORED_SECRET + " RETURN 1");
    assertThat(refusal.isCompiledFrom(outer)).isFalse();
  }

  @Test
  void theFirstStatementRecordedStays() {
    final CommandParsingException failure = new CommandParsingException("refused");

    failure.setCompiledStatement("inner");
    failure.setCompiledStatement("outer");

    assertThat(failure.getCompiledStatement()).isEqualTo("inner");
    assertThat(failure.isCompiledFrom("inner")).isTrue();
    assertThat(failure.isCompiledFrom("outer")).isFalse();
  }

  @Test
  void theBlanksAroundTheTextDoNotCount() {
    final CommandParsingException failure = new CommandParsingException("refused");
    failure.setCompiledStatement("MATCH (n RETURN n");

    assertThat(failure.isCompiledFrom("  \nMATCH (n RETURN n \n")).isTrue();
    assertThat(failure.isCompiledFrom(null)).isFalse();
    assertThat(new CommandParsingException("not marked").isCompiledFrom("MATCH (n RETURN n")).isFalse();
  }

  private void assertRefused(final String language, final String text) {
    for (final boolean command : new boolean[] { false, true }) {
      final Throwable failure = failureOf(language, text, command);

      assertThat(failure).as("%s of %s", command ? "command" : "query", text).isInstanceOf(CommandParsingException.class);
      assertThat(((ArcadeDBException) failure).isCompiledFrom(text)).as("%s of %s", command ? "command" : "query", text).isTrue();
    }
  }

  private Throwable failureOf(final String language, final String text, final boolean command) {
    final Throwable failure = catchThrowable(() -> {
      try (final var resultSet = command ? database.command(language, text) : database.query(language, text)) {
        while (resultSet.hasNext())
          resultSet.next();
      }
    });
    assertThat(failure).as("the failure of %s", text).isNotNull();
    return failure;
  }

  private void drain(final String language, final String text) {
    try (final var resultSet = database.query(language, text)) {
      while (resultSet.hasNext())
        resultSet.next();
    }
  }
}
