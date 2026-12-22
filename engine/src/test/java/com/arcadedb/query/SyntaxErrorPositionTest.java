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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.antlr.SQLErrorListener;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A syntax error says where it is as numbers, not only inside its message (issue #15691).
 * <p>
 * A client that wants to mark the failing token in an editor used to have to read the line and the column out of the
 * message text, which a server in production mode does not send (the free-form {@code detail} is concealed there). The
 * position is bounded and says nothing about the engine, so the exception carries it as fields:
 * <ul>
 *   <li>{@code line}: 1-based, as the message says it;</li>
 *   <li>{@code column}: 0-based, in code points of that line, as the message says it;</li>
 *   <li>{@code length}: the code points of the offending token, 0 for the end of the input.</li>
 * </ul>
 * Only the two ANTLR error listeners know a position: any other {@link CommandParsingException} (a validation of a
 * statement that did parse) carries none, so a client does not call it a syntax error.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SyntaxErrorPositionTest {
  private Database database;

  @BeforeEach
  void setup() {
    database = new DatabaseFactory("./target/databases/syntaxerrorposition").create();
  }

  @AfterEach
  void teardown() {
    if (database != null)
      database.drop();
  }

  @Test
  void aCypherSyntaxErrorOnASecondLineCarriesItsLineColumnAndTokenLength() {
    final CommandParsingException e = parsingFailureOf("opencypher", "MATCH (e:Entity {name: 'Kissimmee'}\nreturn e");

    assertThat(e.hasPosition()).isTrue();
    assertThat(e.getLine()).isEqualTo(2);
    assertThat(e.getColumn()).isEqualTo(0);
    assertThat(e.getLength()).isEqualTo("return".length());
  }

  @Test
  void aCypherSyntaxErrorInTheMiddleOfALineCarriesItsColumn() {
    final CommandParsingException e = parsingFailureOf("opencypher", "RETURN [1, 2,] AS v");

    assertThat(e.getLine()).isEqualTo(1);
    assertThat(e.getColumn()).isEqualTo(13);
    assertThat(e.getLength()).isEqualTo(1);
  }

  @Test
  void aCypherSyntaxErrorAtTheEndOfTheInputHasNoTokenLength() {
    final CommandParsingException e = parsingFailureOf("opencypher", "MATCH (n) RETURN n.");

    assertThat(e.getLine()).isEqualTo(1);
    assertThat(e.getColumn()).isEqualTo(19);
    assertThat(e.getLength()).isEqualTo(0);
  }

  @Test
  void anSqlSyntaxErrorCarriesItsLineColumnAndTokenLength() {
    final CommandParsingException e = parsingFailureOf("sql", "SELECT FROM V wher x");

    assertThat(e).isInstanceOf(CommandSQLParsingException.class);
    assertThat(e.hasPosition()).isTrue();
    assertThat(e.getLine()).isEqualTo(1);
    assertThat(e.getColumn()).isEqualTo(19);
    assertThat(e.getLength()).isEqualTo(1);
  }

  @Test
  void anSqlSyntaxErrorOnASecondLineCarriesItsLine() {
    final CommandParsingException e = parsingFailureOf("sql", "SELECT FROM V\nWHERE ==");

    assertThat(e.getLine()).isEqualTo(2);
    assertThat(e.getColumn()).isGreaterThanOrEqualTo(6);
  }

  @Test
  void theColumnCountsCodePointsAsTheMessageDoes() {
    // two supplementary characters take 4 chars but 2 columns: the failing token is at column 14, not 16
    final String query = "RETURN '😀😀' + ) AS v";
    final CommandParsingException e = parsingFailureOf("opencypher", query);

    assertThat(e.getLine()).isEqualTo(1);
    assertThat(e.getColumn()).isEqualTo(query.codePointCount(0, query.indexOf(')'))).isEqualTo(14);
    assertThat(e.getMessage()).contains("line 1:14");
  }

  @Test
  void aFailureWithoutAParsedPositionHasNone() {
    final CommandParsingException e = new CommandParsingException("Unknown function 'nosuchfunction'");

    assertThat(e.hasPosition()).isFalse();
    assertThat(e.getLine()).isEqualTo(-1);
    assertThat(e.getColumn()).isEqualTo(-1);
    assertThat(e.getLength()).isEqualTo(0);
  }

  @Test
  void aListenerCalledWithoutAnOffendingSymbolStillReportsTheLineAndColumn() {
    // a lexer error has no offending token: the length falls back to one character
    final CommandSQLParsingException e = (CommandSQLParsingException) catchThrowable(
        () -> new SQLErrorListener("SELECT 1 # 2").syntaxError(null, null, 1, 9, "token recognition error", null));

    assertThat(e.getLine()).isEqualTo(1);
    assertThat(e.getColumn()).isEqualTo(9);
    assertThat(e.getLength()).isEqualTo(1);
  }

  // ---------------------------------------------------------------------------------------------------------------------
  // The position is where the PARSER saw the failure. The engine and the HTTP layer trim the command and the Cypher engine
  // strips comments, EXPLAIN / PROFILE and the CYPHER preparser before it parses, so the text the parser saw is the tail of
  // the text the caller typed: rebaseTo() moves the position onto the caller's text, or drops it when it cannot say.
  // ---------------------------------------------------------------------------------------------------------------------

  @Test
  void aStrippedExplainPrefixIsAddedBackToTheColumn() {
    final String typed = "EXPLAIN RETURN [1, 2,] AS v";
    final CommandParsingException e = parsingFailureOf("opencypher", typed);
    assertThat(e.getColumn()).as("the parser saw the text after the keyword").isEqualTo(13);

    e.rebaseTo(typed);

    assertThat(e.getLine()).isEqualTo(1);
    assertThat(e.getColumn()).isEqualTo(typed.indexOf(']'));
  }

  @Test
  void leadingCommentsAndBlankLinesAreAddedBackToTheLineAndColumn() {
    final String typed = "// a comment\n\n  PROFILE\n  MATCH (n RETURN n";
    final CommandParsingException e = parsingFailureOf("opencypher", typed);

    e.rebaseTo(typed);

    // the failing token is the RETURN of the fourth line
    assertThat(e.getLine()).isEqualTo(4);
    assertThat(e.getColumn()).isEqualTo("  MATCH (n ".length());
    assertThat(e.getLength()).isEqualTo("RETURN".length());
  }

  @Test
  void theCypherPreparserPrefixIsAddedBackToTheColumn() {
    final String typed = "CYPHER 5 RETURN [1, 2,] AS v";
    final CommandParsingException e = parsingFailureOf("opencypher", typed);

    e.rebaseTo(typed);

    assertThat(e.getColumn()).isEqualTo(typed.indexOf(']'));
  }

  @Test
  void aTrailingSemicolonAndBlanksDoNotMoveThePosition() {
    final String typed = "  \nRETURN [1, 2,] AS v ;  \n";
    final CommandParsingException e = parsingFailureOf("opencypher", typed);

    e.rebaseTo(typed);

    assertThat(e.getLine()).isEqualTo(2);
    assertThat(e.getColumn()).isEqualTo("RETURN [1, 2".length() + 1);
  }

  @Test
  void anSqlStatementWithLeadingBlankLinesKeepsThePositionOfTheText() {
    final String typed = "\n\n  SELECT FROM V wher x";
    final CommandParsingException e = parsingFailureOf("sql", typed);

    e.rebaseTo(typed);

    assertThat(e.getLine()).isEqualTo(3);
    assertThat(e.getColumn()).isEqualTo("  SELECT FROM V wher ".length());
  }

  // the server adds the closing semicolon of a script to the text it parses, so the parsed text is one character longer
  @Test
  void aScriptTerminatorTheServerAddedDoesNotMoveThePositionNorDropsIt() {
    final String typed = "SELECT FROM V wher x";
    final CommandParsingException e = parsingFailureOf("sql", typed + ";");

    e.rebaseTo(typed);

    assertThat(e.hasPosition()).isTrue();
    assertThat(e.getLine()).isEqualTo(1);
    assertThat(e.getColumn()).isEqualTo("SELECT FROM V wher ".length());
  }

  @Test
  void anSqlStatementWithLeadingBlanksAndItsOwnSemicolonKeepsItsPosition() {
    final String typed = "\n\n  SELECT FROM V wher x;\n";
    final CommandParsingException e = parsingFailureOf("sql", typed.trim());

    e.rebaseTo(typed);

    assertThat(e.getLine()).isEqualTo(3);
    assertThat(e.getColumn()).isEqualTo("  SELECT FROM V wher ".length());
  }

  @Test
  void aScriptTerminatorAfterLeadingBlankLinesAddsBackTheLines() {
    final String typed = "\n\n  SELECT FROM V wher x";
    final CommandParsingException e = parsingFailureOf("sql", typed.trim() + ";");

    e.rebaseTo(typed);

    assertThat(e.getLine()).isEqualTo(3);
    assertThat(e.getColumn()).isEqualTo("  SELECT FROM V wher ".length());
  }

  // the failure is AT the semicolon the server added, which is after the last character the caller typed
  @Test
  void aFailureAtTheTerminatorTheServerAddedIsAtTheEndOfTheCallersTextWithNoToken() {
    final CommandParsingException atTerminator = new CommandParsingException("x").setPosition("SLEEP;", 1, 5, 1);
    atTerminator.rebaseTo("SLEEP");
    assertThat(atTerminator.getColumn()).isEqualTo(5);
    assertThat(atTerminator.getLength()).isZero();

    // the parser fails at the end of the input, which is after the semicolon it was given: still the end of the caller's text
    final CommandParsingException afterIt = new CommandParsingException("x").setPosition("IF (true) { RETURN 1;", 1, 21, 1);
    afterIt.rebaseTo("IF (true) { RETURN 1");
    assertThat(afterIt.getColumn()).isEqualTo("IF (true) { RETURN 1".length());
    assertThat(afterIt.getLength()).isZero();

    final CommandParsingException before = new CommandParsingException("x").setPosition("SELECT FROM V wher x;", 1, 19, 1);
    before.rebaseTo("SELECT FROM V wher x");
    assertThat(before.getLength()).as("a token before the terminator keeps its length").isEqualTo(1);

    final CommandParsingException typed = new CommandParsingException("x").setPosition("SLEEP;", 1, 5, 1);
    typed.rebaseTo("SLEEP;");
    assertThat(typed.getLength()).as("a semicolon the caller typed is a token").isEqualTo(1);
  }

  // The same text as the nested statement at the end of the caller's text is not the statement that failed when it is in a
  // comment or in a string: the position would mark a comment
  @Test
  void aTailInsideACommentOrAStringIsNotTheStatementThatFailed() {
    final String nested = "MATCH (n RETURN n";
    final String call = "CALL apoc.cypher.run('" + nested + "', {}) YIELD value RETURN value";

    for (final String typed : new String[] { call + "\n// " + nested, call + " /* " + nested, call + " RETURN '" + nested,
        "RETURN 1 -- " + nested }) {
      final CommandParsingException e = new CommandParsingException("x").setPosition(nested, 1, 9, 6);
      e.rebaseTo(typed);
      assertThat(e.hasPosition()).as(typed).isFalse();
    }

    // the same through the engine
    final String typed = call + "\n// " + nested;
    final Throwable thrown = catchThrowable(() -> {
      try (final ResultSet rs = database.query("opencypher", typed)) {
        while (rs.hasNext())
          rs.next();
      }
    });
    final CommandParsingException e = CauseChain.find(thrown, CommandParsingException.class);
    assertThat(e).isNotNull();
    e.rebaseTo(typed);
    assertThat(e.hasPosition()).isFalse();
  }

  @Test
  void aCommentWithAnApostropheInFrontOfTheStatementDoesNotHideIt() {
    final String typed = "// don't look\n  /* nor 'this */ EXPLAIN MATCH (n RETURN n";
    final CommandParsingException e = new CommandParsingException("x").setPosition("MATCH (n RETURN n", 1, 9, 6);

    e.rebaseTo(typed);

    assertThat(e.hasPosition()).isTrue();
    assertThat(e.getLine()).isEqualTo(2);
    assertThat(e.getColumn()).isEqualTo("  /* nor 'this */ EXPLAIN MATCH (n ".length());
  }

  @Test
  void aSyntaxErrorOfAnestedStatementIsNotAPlaceInTheOuterOne() {
    // the failure is in the string the procedure runs, not in the caller's text: no mark in the caller's text can be right
    final String typed = "CALL apoc.cypher.run('MATCH (n RETURN n', {}) YIELD value RETURN value";
    final Throwable thrown = catchThrowable(() -> {
      try (final ResultSet rs = database.query("opencypher", typed)) {
        while (rs.hasNext())
          rs.next();
      }
    });
    final CommandParsingException e = CauseChain.find(thrown, CommandParsingException.class);
    assertThat(e).as("the nested statement is refused as a syntax error").isNotNull();
    assertThat(e.hasPosition()).as("the nested parse knows its own text").isTrue();

    e.rebaseTo(typed);

    assertThat(e.hasPosition()).isFalse();
  }

  @Test
  void rebasingIsIdempotentAndNeedsTheTextTheParserSaw() {
    final CommandParsingException known = new CommandParsingException("x").setPosition("RETURN 1 +", 1, 10, 0);
    known.rebaseTo("  RETURN 1 +");
    known.rebaseTo("  RETURN 1 +");
    assertThat(known.getColumn()).isEqualTo(12);
    assertThat(known.getLine()).isEqualTo(1);

    // no text to rebase onto, or text the parser did not see (a different statement)
    final CommandParsingException noText = new CommandParsingException("x").setPosition("RETURN 1 +", 1, 10, 0);
    noText.rebaseTo(null);
    assertThat(noText.hasPosition()).isFalse();

    final CommandParsingException other = new CommandParsingException("x").setPosition("RETURN 1 +", 1, 10, 0);
    other.rebaseTo("MATCH (n) RETURN n");
    assertThat(other.hasPosition()).isFalse();

    // a position that was set without the text it refers to cannot be moved
    final CommandParsingException unknownText = new CommandParsingException("x").setPosition(null, 1, 1, 1);
    unknownText.rebaseTo("RETURN 1 +");
    assertThat(unknownText.hasPosition()).isFalse();
  }

  @Test
  void aSecondLineErrorOfAStrippedTextOnlyShiftsTheLine() {
    final CommandParsingException e = new CommandParsingException("x").setPosition("RETURN 1\n+ )", 2, 2, 1);

    e.rebaseTo("EXPLAIN\nRETURN 1\n+ )");

    assertThat(e.getLine()).isEqualTo(3);
    assertThat(e.getColumn()).isEqualTo(2);
  }

  private CommandParsingException parsingFailureOf(final String language, final String query) {
    final Throwable thrown = catchThrowable(() -> {
      try (final ResultSet rs = database.query(language, query)) {
        while (rs.hasNext())
          rs.next();
      }
    });

    assertThat(thrown).as("query <%s> must be rejected as a syntax error", query).isInstanceOf(CommandParsingException.class);
    return (CommandParsingException) thrown;
  }
}
