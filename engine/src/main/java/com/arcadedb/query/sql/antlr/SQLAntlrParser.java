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
package com.arcadedb.query.sql.antlr;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.query.literal.LiteralParameterizer;
import com.arcadedb.query.sql.grammar.SQLLexer;
import com.arcadedb.query.sql.grammar.SQLParser;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.WhereClause;
import org.antlr.v4.runtime.BailErrorStrategy;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.DefaultErrorStrategy;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.misc.ParseCancellationException;

import java.util.List;

/**
 * ANTLR4-based SQL parser for ArcadeDB.
 * <p>
 * This class wraps the ANTLR-generated lexer and parser, providing a clean API
 * for parsing SQL statements into ArcadeDB's internal AST representation.
 * <p>
 * It produces the same AST node types that the retired JavaCC-based parser used to, ensuring
 * 100% backward compatibility with existing code.
 * <p>
 * Usage:
 * <pre>
 *   SQLAntlrParser parser = new SQLAntlrParser(database);
 *   Statement stmt = parser.parse("SELECT * FROM User WHERE name = 'John'");
 * </pre>
 */
public record SQLAntlrParser(Database database) {

  /**
   * Create a new SQL parser.
   *
   * @param database The database context (may be null for syntax-only parsing)
   */
  public SQLAntlrParser {
  }

  /**
   * Parse a single SQL statement.
   *
   * @param sqlText The SQL text to parse
   * @return The parsed Statement object
   * @throws CommandSQLParsingException if the SQL is invalid
   */
  public Statement parse(final String sqlText) throws CommandSQLParsingException {
    return parseWithTree(sqlText).statement();
  }

  /**
   * A parsed statement together with the parse tree it was built from, for a caller that decides something on the tree itself
   * (see {@link SQLLiteralParameterizer}).
   *
   * @param statement the parsed statement
   * @param tree      the parse tree of the whole text
   */
  public record ParsedTree(Statement statement, SQLParser.ParseContext tree) {
  }

  /**
   * Parses a single SQL statement like {@link #parse(String)}, also returning its parse tree.
   *
   * @param sqlText The SQL text to parse
   * @return The parsed Statement object and its parse tree
   * @throws CommandSQLParsingException if the SQL is invalid
   */
  public ParsedTree parseWithTree(final String sqlText) throws CommandSQLParsingException {
    return parseWithTree(sqlText, null);
  }

  /**
   * Parses a single SQL statement like {@link #parseWithTree(String)}, from the tokens a lexer already produced for this very
   * text, so a text the caller had to lex to look at is not lexed twice (issue #13239). The stream is bounded in its nesting depth
   * exactly as one this parser lexes itself.
   *
   * @param sqlText the SQL text
   * @param lexed   the token stream of {@code sqlText}, filled and read to its end without a lexer error, or null to lex the text
   *
   * @return The parsed Statement object and its parse tree
   * @throws CommandSQLParsingException if the SQL is invalid
   */
  public ParsedTree parseWithTree(final String sqlText, final CommonTokenStream lexed) throws CommandSQLParsingException {
    StatementLengthLimit.checkSql(database, sqlText);
    try {
      final SQLErrorListener errorListener = new SQLErrorListener(sqlText);

      final CommonTokenStream tokens;
      if (lexed != null) {
        // read from the start, whoever has read it before
        lexed.seek(0);
        checkExpressionDepth(lexed);
        tokens = lexed;
      } else {
        // Create lexer
        final CharStream input = CharStreams.fromString(sqlText);
        final SQLLexer lexer = new SQLLexer(input);

        // Remove the default error listener (prints to stderr) and install ours before any token is
        // pulled from the lexer - tokenize() below fills the whole stream eagerly, so the listener must
        // already be in place or a lexer-level error (e.g. a malformed string escape) is only logged,
        // never thrown, and the query silently falls through to parsing a mangled token stream.
        lexer.removeErrorListeners();
        lexer.addErrorListener(errorListener);

        // Create token stream
        tokens = tokenize(lexer);
      }

      // Create parser
      final SQLParser parser = new SQLParser(tokens);

      // Remove default error listeners (they print to stderr) and add our custom one
      parser.removeErrorListeners();
      parser.addErrorListener(errorListener);

      // Parse the SQL using two-stage strategy:
      // 1. Try SLL mode first (faster, handles most cases)
      // 2. Fall back to ALL(*) mode if SLL fails (handles ambiguous grammars)
      SQLParser.ParseContext parseTree;
      try {
        parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
        parser.setErrorHandler(new BailErrorStrategy());
        parseTree = parser.parse();
      } catch (final ParseCancellationException e) {
        // SLL mode failed, try again with ALL(*) mode
        tokens.seek(0);
        parser.reset();
        parser.getInterpreter().setPredictionMode(PredictionMode.LL);
        parser.setErrorHandler(new DefaultErrorStrategy());
        parseTree = parser.parse();
      }

      // Build AST
      // The parser has read the whole text (the rule ends in EOF), so every token is in the stream: a bulk text is known before
      // the tree is built, and the builder keeps each statement it creates out of the plan cache (issue #12605)
      final boolean bulk = isKeptOutOfCaches(sqlText, tokens);
      final SQLASTBuilder builder = new SQLASTBuilder(bulk);
      final Statement stmt = (Statement) builder.visit(parseTree);

      // Set original statement text (used for caching and error messages)
      if (stmt != null) {
        stmt.originalStatementAsString = sqlText;
        if (bulk)
          stmt.excludeFromPlanCache();
      }

      return new ParsedTree(stmt, parseTree);

    } catch (final CommandSQLParsingException e) {
      // Re-throw parsing exceptions as-is
      throw e;
    } catch (final Exception e) {
      // Wrap other exceptions
      throw new CommandSQLParsingException("Error parsing SQL: " + e.getMessage(), e);
    }
  }

  /**
   * Parse multiple SQL statements (SQL script).
   *
   * @param sqlScript The SQL script containing multiple statements
   * @return List of parsed Statement objects
   * @throws CommandSQLParsingException if any statement is invalid
   */
  public List<Statement> parseScript(final String sqlScript) throws CommandSQLParsingException {
    StatementLengthLimit.checkSql(database, sqlScript);
    try {
      // Create lexer
      final CharStream input = CharStreams.fromString(sqlScript);
      final SQLLexer lexer = new SQLLexer(input);

      // See the note in parse() - the lexer's error listener must be attached before tokenize() fills
      // the token stream, or a lexer-level error is only logged, never thrown.
      final SQLErrorListener errorListener = new SQLErrorListener(sqlScript);
      lexer.removeErrorListeners();
      lexer.addErrorListener(errorListener);

      // Create token stream
      final CommonTokenStream tokens = tokenize(lexer);

      // Create parser
      final SQLParser parser = new SQLParser(tokens);

      // Remove default error listeners and add our custom one
      parser.removeErrorListeners();
      parser.addErrorListener(errorListener);

      // Parse the script using two-stage strategy (SLL first, then ALL(*) on failure)
      SQLParser.ParseScriptContext parseTree;
      try {
        parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
        parser.setErrorHandler(new BailErrorStrategy());
        parseTree = parser.parseScript();
      } catch (final ParseCancellationException e) {
        tokens.seek(0);
        parser.reset();
        parser.getInterpreter().setPredictionMode(PredictionMode.LL);
        parser.setErrorHandler(new DefaultErrorStrategy());
        parseTree = parser.parseScript();
      }

      // Build AST
      // A script is parsed on every execution, never through the statement cache, so the plan cache is the only one its
      // statements can reach. The literals are counted over the whole script, so a bulk script keeps all of its statements out,
      // nested ones included, as the builder creates them (issue #12605). A long script too: the plans are keyed by its text
      final boolean bulk = isKeptOutOfCaches(sqlScript, tokens);
      final SQLASTBuilder builder = new SQLASTBuilder(bulk);
      final List<Statement> statements = (List<Statement>) builder.visit(parseTree);

      // Set original statement text for each statement
      if (statements != null) {
        for (final Statement stmt : statements) {
          // For now, set the entire script as the original text
          // TODO: Track individual statement positions
          stmt.originalStatementAsString = sqlScript;
          if (bulk)
            stmt.excludeFromPlanCache();
        }
      }

      return statements;

    } catch (final CommandSQLParsingException e) {
      throw e;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Error parsing SQL script: " + e.getMessage(), e);
    }
  }

  /**
   * Parse a standalone expression (for use in programmatic contexts).
   *
   * @param exprText The expression text to parse
   * @return The parsed Expression object
   * @throws CommandSQLParsingException if the expression is invalid
   */
  public Expression parseExpression(final String exprText) throws CommandSQLParsingException {
    StatementLengthLimit.checkSql(database, exprText);
    try {
      // Create lexer
      final CharStream input = CharStreams.fromString(exprText);
      final SQLLexer lexer = new SQLLexer(input);

      // See the note in parse() - the lexer's error listener must be attached before tokenize() fills
      // the token stream, or a lexer-level error is only logged, never thrown.
      final SQLErrorListener errorListener = new SQLErrorListener(exprText);
      lexer.removeErrorListeners();
      lexer.addErrorListener(errorListener);

      // Create token stream
      final CommonTokenStream tokens = tokenize(lexer);

      // Create parser
      final SQLParser parser = new SQLParser(tokens);

      // Remove default error listeners and add our custom one
      parser.removeErrorListeners();
      parser.addErrorListener(errorListener);

      // Parse the expression using two-stage strategy (SLL first, then ALL(*) on failure)
      SQLParser.ParseExpressionContext parseTree;
      try {
        parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
        parser.setErrorHandler(new BailErrorStrategy());
        parseTree = parser.parseExpression();
      } catch (final ParseCancellationException e) {
        tokens.seek(0);
        parser.reset();
        parser.getInterpreter().setPredictionMode(PredictionMode.LL);
        parser.setErrorHandler(new DefaultErrorStrategy());
        parseTree = parser.parseExpression();
      }

      // Build AST
      final SQLASTBuilder builder = new SQLASTBuilder();

      return (Expression) builder.visit(parseTree);

    } catch (final CommandSQLParsingException e) {
      throw e;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Error parsing expression: " + e.getMessage(), e);
    }
  }

  /**
   * Parse a WHERE clause condition (for use in programmatic contexts).
   *
   * @param conditionText The condition text to parse
   * @return The parsed WhereClause object
   * @throws CommandSQLParsingException if the condition is invalid
   */
  public WhereClause parseCondition(final String conditionText) throws CommandSQLParsingException {
    StatementLengthLimit.checkSql(database, conditionText);
    try {
      // Create lexer
      final CharStream input = CharStreams.fromString(conditionText);
      final SQLLexer lexer = new SQLLexer(input);

      // See the note in parse() - the lexer's error listener must be attached before tokenize() fills
      // the token stream, or a lexer-level error is only logged, never thrown.
      final SQLErrorListener errorListener = new SQLErrorListener(conditionText);
      lexer.removeErrorListeners();
      lexer.addErrorListener(errorListener);

      // Create token stream
      final CommonTokenStream tokens = tokenize(lexer);

      // Create parser
      final SQLParser parser = new SQLParser(tokens);

      // Remove default error listeners and add our custom one
      parser.removeErrorListeners();
      parser.addErrorListener(errorListener);

      // Parse the condition using two-stage strategy (SLL first, then ALL(*) on failure)
      SQLParser.ParseConditionContext parseTree;
      try {
        parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
        parser.setErrorHandler(new BailErrorStrategy());
        parseTree = parser.parseCondition();
      } catch (final ParseCancellationException e) {
        tokens.seek(0);
        parser.reset();
        parser.getInterpreter().setPredictionMode(PredictionMode.LL);
        parser.setErrorHandler(new DefaultErrorStrategy());
        parseTree = parser.parseCondition();
      }

      // Build AST
      final SQLASTBuilder builder = new SQLASTBuilder();

      return (WhereClause) builder.visit(parseTree);

    } catch (final CommandSQLParsingException e) {
      throw e;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Error parsing condition: " + e.getMessage(), e);
    }
  }

  /**
   * Get the database associated with this parser.
   *
   * @return The database, or null if none was provided
   */
  @Override
  public Database database() {
    return database;
  }

  /**
   * Whether the text is longer than {@link LiteralParameterizer#MAX_CACHED_TEXT_LENGTH}, or holds more literals than a shape
   * records, counted as the SQL literal scan counts them (see {@link LiteralParameterizer#holdsMoreLiteralsThanAShape}). The
   * statement of such a text is kept out of the statement cache (issue #12350) and its plans out of the plan cache
   * (issue #12605).
   */
  private static boolean isKeptOutOfCaches(final String text, final CommonTokenStream tokens) {
    return text.length() > LiteralParameterizer.MAX_CACHED_TEXT_LENGTH
        || LiteralParameterizer.holdsMoreLiteralsThanAShape(tokens.getTokens(), SQLLiteralParameterizer::isCandidate);
  }

  /**
   * Builds the token stream and bounds its parenthesis nesting depth before any parse is attempted.
   * <p>
   * The grammar resolves the ambiguity between the several rules that all start with a bare '(' - a
   * parenthesized expression, condition, or sub-statement - by trying a fast SLL prediction first and
   * falling back to full ALL(*) prediction on failure. For deeply nested parentheses that fallback's cost
   * grows steeply enough that a query of only a few KB can tie up a worker thread for minutes without ever
   * crashing (issue #5851's follow-up: unlike the OpenCypher parser, this one is not at risk of a
   * StackOverflowError from the same input - it costs far fewer Java stack frames per nesting level - but it
   * is at risk of this far worse failure mode, an unbounded hang rather than a fast error). Counting on the
   * token stream rather than raw characters means a '(' inside a string literal or comment - already lexed
   * as part of that token, never as a standalone LPAREN - is not miscounted.
   */
  private CommonTokenStream tokenize(final SQLLexer lexer) {
    final CommonTokenStream tokens = new CommonTokenStream(lexer);
    tokens.fill(); // the parser reuses this same fully-buffered stream
    checkExpressionDepth(tokens);
    return tokens;
  }

  /**
   * Reads the limit off the database rather than off the enum (issue #7922).
   * <p>
   * {@code SQL_MAX_EXPRESSION_DEPTH} is declared {@code SCOPE.DATABASE}, so
   * {@code ALTER DATABASE 'arcadedb.sql.maxExpressionDepth' <n>} is the documented way to raise it - which is
   * exactly what the refusal below tells the user to do. Reading the enum made that advice impossible to follow:
   * the per-database value was written and never consulted, so the only thing that moved the limit was the
   * JVM-wide default, which lowers the protection for every other database on the server. Same shape, and same
   * fix, as #7786. A null database is a syntax-only parse with no per-database configuration to consult, so it
   * keeps the JVM default.
   */
  private void checkExpressionDepth(final CommonTokenStream tokens) {
    final int maxDepth = database == null ?
        GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH.getValueAsInteger() :
        database.getConfiguration().getValueAsInteger(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH);
    int depth = 0;
    for (final Token token : tokens.getTokens()) {
      if (token.getChannel() != Token.DEFAULT_CHANNEL)
        continue;
      switch (token.getType()) {
      case SQLLexer.LPAREN, SQLLexer.LBRACKET, SQLLexer.LBRACE, SQLLexer.CASE:
        if (++depth > maxDepth)
          throw new CommandSQLParsingException(
              "Expression nesting exceeds the maximum allowed depth of " + maxDepth
                  + " (parentheses, brackets, maps or CASE expressions nested inside one another). This protects the "
                  + "server from a query that ties up a worker thread for a very long time or overflows its stack; raise "
                  + "'arcadedb.sql.maxExpressionDepth' if this is a legitimate query.");
        break;
      case SQLLexer.RPAREN, SQLLexer.RBRACKET, SQLLexer.RBRACE, SQLLexer.END:
        if (depth > 0)
          --depth;
        break;
      default:
        break;
      }
    }
  }
}
