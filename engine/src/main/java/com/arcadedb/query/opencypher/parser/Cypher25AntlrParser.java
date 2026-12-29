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
package com.arcadedb.query.opencypher.parser;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.function.CypherBuiltinFunctions;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.query.literal.LiteralParameterizer;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.grammar.Cypher25Lexer;
import com.arcadedb.query.opencypher.grammar.Cypher25Parser;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.rewriter.ExpressionRewriter;
import com.arcadedb.utility.StringUtils;
import org.antlr.v4.runtime.BailErrorStrategy;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.DefaultErrorStrategy;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.antlr.v4.runtime.tree.ParseTree;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Cypher parser using ANTLR4 with the official Cypher 2.5 grammar.
 * This replaces the regex-based parser with a proper grammar-based implementation.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class Cypher25AntlrParser {
  /** Slack over the guard's limit: this count also sees brackets the guard does not count, and the guard stays the one that words the limit. */
  private static final int PRE_CHECK_SLACK = 20;

  // The database whose configuration the per-database parse limits are read from (issue #7922). Null for a
  // syntax-only parse with no database in hand, which keeps the JVM-wide defaults.
  private final Database database;

  /**
   * Creates a parser with no database, so every {@code SCOPE.DATABASE} parse limit falls back to its JVM-wide
   * default. For a syntax-only parse (see {@code DoWhen.branchMayWrite}); a parse that runs on behalf of a
   * database should use {@link #Cypher25AntlrParser(Database)} so {@code ALTER DATABASE} reaches it.
   */
  public Cypher25AntlrParser() {
    this(null);
  }

  public Cypher25AntlrParser(final Database database) {
    this.database = database;
  }

  /** The database this parser belongs to, or null for a syntax-only parse. */
  Database getDatabase() {
    return database;
  }

  /**
   * A parsed query: its AST plus the names of every parameter the query text references.
   * <p>
   * The parameter names belong to the text rather than to the AST - they are collected from the parse
   * tree, where every {@code $name} appears as a {@code parameterName} node no matter which clause,
   * subquery or inline map it was written in, and where an occurrence inside a string literal or a
   * comment is not a node at all. Carrying them next to the statement means the caller can check the
   * supplied parameter map without re-scanning the query on every execution.
   *
   * @param statement               the parsed AST
   * @param parameters              names referenced by the query, without the leading {@code $}, in the order they
   *                                appear; empty when the query is parameterless
   * @param namespacedFunctionCalls the namespaced function calls ({@code mylib.f}, {@code apoc.coll.sortMulti}) no
   *                                built-in function answers, as written: only the database knows whether they name a
   *                                user-defined function, so they are resolved before every execution, where an
   *                                unknown one is refused as an unknown plain function is at parse time (issue #11115);
   *                                empty for the common query that calls none
   * @param calledProcedures        the procedure names of every {@code CALL} of the query, nested ones and every branch
   *                                included, as written: resolved before every execution, so an unknown one is refused when
   *                                the statement is planned, whether or not a row reaches it (issue #13919); empty for the
   *                                common query that has no {@code CALL}
   * @param bulk                    whether the text holds more literals than a shape records
   *                                ({@link LiteralParameterizer#MAX_LITERALS}): the data of a bulk write written in, kept out of
   *                                the statement cache (issue #12350) and out of the plan cache, whose key would be the whole
   *                                text (issue #12605)
   */
  public record ParsedQuery(CypherStatement statement, Set<String> parameters, List<String> namespacedFunctionCalls,
                            List<String> calledProcedures, boolean bulk) {
  }

  /**
   * Parses a Cypher query string into a CypherStatement AST.
   *
   * @param query the Cypher query string
   * @return parsed CypherStatement
   * @throws CommandParsingException if query cannot be parsed
   */
  public CypherStatement parse(final String query) {
    return parseQuery(query).statement();
  }

  /**
   * Parses a Cypher query string into its AST and the set of parameter names it references.
   *
   * @param query the Cypher query string
   * @return the parsed statement and its referenced parameter names
   * @throws CommandParsingException if query cannot be parsed
   */
  public ParsedQuery parseQuery(final String query) {
    return parseQueryWithTree(query).parsed();
  }

  /**
   * A parsed query together with the parse tree it was built from, for a caller that decides something on the tree itself
   * (see {@link CypherLiteralParameterizer}).
   *
   * @param parsed the parsed query
   * @param tree   the parse tree of the whole statement
   */
  public record ParsedTree(ParsedQuery parsed, Cypher25Parser.StatementContext tree) {
  }

  /**
   * Parses a Cypher query string like {@link #parseQuery(String)}, also returning its parse tree.
   *
   * @param query the Cypher query string
   * @return the parsed statement, its referenced parameter names and its parse tree
   * @throws CommandParsingException if query cannot be parsed
   */
  public ParsedTree parseQueryWithTree(final String query) {
    if (query == null || query.trim().isEmpty())
      throw new CommandParsingException("Query cannot be empty");
    StatementLengthLimit.checkCypher(database, query);

    // CYPHER_MAX_EXPRESSION_DEPTH is SCOPE.DATABASE, so it is read off this parser's database rather than off the
    // enum (issue #7922), and bound for the whole parse: the guard installed on the ANTLR parser below is only
    // half of it, the other half being the AST rewriter, which runs on a JVM-wide shared instance and so reads
    // the limit back from the thread rather than from a field. The binding is restored, not cleared, so a parse
    // nested inside another does not drop the outer one's limit on the way out.
    //
    // Resolved per parse rather than cached on this instance: the parser is long-lived (one per database, held by
    // CypherStatementCache), so caching would pin whatever the setting was when the database opened and leave
    // ALTER DATABASE just as inert as reading the enum did.
    final int maxExpressionDepth = ExpressionRewriter.maxExpressionDepth(database);
    final Integer previousMaxDepth = ExpressionRewriter.bindMaxExpressionDepth(maxExpressionDepth);
    final int maxClauses = maxClauses(database);

    try {
      final Cypher25Lexer lexer = new Cypher25Lexer(CharStreams.fromString(query));

      // Custom error handling, shared by lexer and parser (CypherErrorListener holds only the text it is attached to). Attached to the
      // lexer BEFORE checkDeprecatedSyntax below, which calls tokens.fill() and so eagerly lexes the whole input
      // up front: without a listener here, a lexer-level error (an unterminated string, a malformed escape
      // sequence, an unrecognized character) is handled by ANTLR's default ConsoleErrorListener - prints to
      // stderr, never throws - and default lexer recovery drops the offending token and carries on, which can
      // silently produce a different CypherStatement instead of a clear syntax error (issue #5958, same failure
      // class fixed for the SQL engine in #5957/#5951).
      final CypherErrorListener errorListener = new CypherErrorListener(query);
      lexer.removeErrorListeners();
      lexer.addErrorListener(errorListener);

      final CommonTokenStream tokens = new CommonTokenStream(lexer);

      // Reject deprecated/legacy Cypher syntax with an actionable hint before the generic ANTLR parse,
      // which would otherwise produce a cryptic "Unexpected input" error (issue #4141). Reuses this same
      // token stream, so no second lex. The catch below re-throws CommandParsingException as-is.
      checkDeprecatedSyntax(query, tokens);

      // linear, before either parse stage: a statement that fails to parse is parsed again in full LL, whose cost on a nested searched CASE
      // grows with the square of the depth, so a deep one is refused here instead (issue #14148)
      checkNestingBeforeParsing(tokens, maxExpressionDepth);

      final Cypher25Parser parser = new Cypher25Parser(tokens);

      // Parse the statement
      final Cypher25Parser.StatementContext statementContext = parseInTwoStages(parser, tokens, errorListener, maxExpressionDepth,
          maxClauses, Cypher25Parser::statement);

      // Ensure all input was consumed (no trailing tokens)
      final Token nextToken = parser.getTokenStream().LT(1);
      if (nextToken.getType() != Token.EOF) {
        // Build helpful error message with line number and context
        final int line = nextToken.getLine();
        final int column = nextToken.getCharPositionInLine();
        final String[] lines = query.split("\n");
        final String errorLine = line > 0 && line <= lines.length ? lines[line - 1] : "";

        final StringBuilder errorMsg = new StringBuilder();
        errorMsg.append(String.format(Locale.ROOT, "Unexpected input '%s' at line %d, column %d\n",
            nextToken.getText(), line, column));

        if (!errorLine.isEmpty()) {
          errorMsg.append("  ").append(errorLine.trim()).append("\n");
          errorMsg.append("  ").append(" ".repeat(Math.max(0, column))).append("^");
        }

        throw new CommandParsingException(errorMsg.toString());
      }

      // USE can only name the database this parser belongs to (issue #9940). Checked here, where the database is known, and
      // on the tree, so a USE anywhere - a leading clause, before a braced query, inside a subquery - is reached. The walk
      // runs only for a query holding the USE keyword at all.
      // No database only on DoWhen's read-only probe (new Cypher25AntlrParser().parse(q).isReadOnly()), which never executes
      // the statement: every query that runs is parsed by CypherStatementCache, with its database, and is checked here
      if (database != null && containsToken(tokens, Cypher25Lexer.USE))
        checkUseClauses(statementContext, database.getName());

      // Build AST using visitor
      final CypherASTBuilder astBuilder = new CypherASTBuilder();
      final CypherStatement statement;
      try {
        statement = astBuilder.visitStatement(statementContext);
      } catch (final UnconfirmedSubqueryCallException e) {
        throw unknownNameOrRefusal(e, statementContext);
      }

      CypherSemanticValidator.validate(statement);
      // After validation, which refuses a statement before anything is marked: an IN over a variable bound to a stored value
      // compares a scalar there as a one-element list, like an IN over the property itself (issue #14912)
      RunTimeTypedInOperands.mark(statement);
      // After validation too, which reports what the query wrote; the star of RETURN *, expr AS alias becomes the variables it
      // stands for, so no execution path has to know a star can share a RETURN with other items (issue #11556)
      ReturnScope.expandStarMixedWithItems(statement);

      // After validation, so that an error names the query as written (issue #9598)
      final CypherStatement rewritten = OptionalMatchAntiJoinRewriter.rewrite(statement);
      // Only a CALL token makes a CallClause, so the common statement with none skips the walk of the AST
      final List<String> calledProcedures = containsToken(tokens, Cypher25Lexer.CALL) ?
          CypherFunctionFactory.collectCalledProcedures(rewritten) :
          List.of();
      return new ParsedTree(new ParsedQuery(rewritten, collectParameterNames(statementContext, query),
          collectNamespacedFunctionCalls(statementContext), calledProcedures, isKeptOutOfCaches(query, tokens)), statementContext);

    } catch (final CommandParsingException e) {
      // semantic-validation and explicit parse errors already carry a clear, actionable message
      // (e.g. AmbiguousAggregationExpression, UndefinedVariable, "Unexpected input ...") - surface it
      throw e;
    } catch (final UnknownProcedureException e) {
      // the procedure a refused subquery body names, which nothing answers: reported as CallStep reports it (issue #13808)
      throw e;
    } catch (final StackOverflowError e) {
      // Safety net for a nesting the guard does not count: a client error, never a raw Error out of db.query() (issue #9051)
      throw new CommandParsingException("Query is too deeply nested to be parsed (stack exhausted); simplify the query", e);
    } catch (final Exception e) {
      throw new CommandParsingException("Failed to parse Cypher query: " + query, e);
    } finally {
      ExpressionRewriter.restoreMaxExpressionDepth(previousMaxDepth);
    }
  }

  /**
   * Whether the query is longer than {@link LiteralParameterizer#MAX_CACHED_TEXT_LENGTH}, or holds more literals than a shape
   * records, counted as the openCypher literal scan counts them (see {@link LiteralParameterizer#holdsMoreLiteralsThanAShape},
   * issue #12605). Called once the parser has read the whole query, so every token is in the stream.
   */
  private static boolean isKeptOutOfCaches(final String query, final CommonTokenStream tokens) {
    return query.length() > LiteralParameterizer.MAX_CACHED_TEXT_LENGTH
        || LiteralParameterizer.holdsMoreLiteralsThanAShape(tokens.getTokens(), CypherLiteralParameterizer::isCandidate);
  }

  /**
   * Checks that {@code tail} is exactly the {@code YIELD}/{@code WHERE} clause the grammar allows at the end of a {@code SHOW} or
   * {@code TERMINATE} command ({@code showCommandYield}): {@code YIELD} items with their {@code ORDER BY}, {@code SKIP},
   * {@code LIMIT} and {@code WHERE}, then an optional {@code RETURN}, or a lone {@code WHERE}. Nothing else follows it.
   *
   * @param tail the text of the clause, from its {@code YIELD} or {@code WHERE}
   *
   * @throws CommandParsingException if the text is not that clause
   */
  public void checkShowCommandYield(final String tail) {
    StatementLengthLimit.checkCypher(database, tail);
    final int maxExpressionDepth = ExpressionRewriter.maxExpressionDepth(database);
    final int maxClauses = maxClauses(database);

    try {
      final CypherErrorListener errorListener = new CypherErrorListener(tail);
      final Cypher25Lexer lexer = new Cypher25Lexer(CharStreams.fromString(tail));
      lexer.removeErrorListeners();
      lexer.addErrorListener(errorListener);

      final CommonTokenStream tokens = new CommonTokenStream(lexer);
      final Cypher25Parser parser = new Cypher25Parser(tokens);
      parseInTwoStages(parser, tokens, errorListener, maxExpressionDepth, maxClauses, Cypher25Parser::showCommandYield);

      final Token next = tokens.LT(1);
      if (next.getType() != Token.EOF)
        throw new CommandParsingException(String.format(Locale.ROOT,
            "Unexpected input '%s' at line %d, column %d: only YIELD, WHERE and RETURN may follow a SHOW command", next.getText(),
            next.getLine(), next.getCharPositionInLine()));
    } catch (final StackOverflowError e) {
      throw new CommandParsingException("Query is too deeply nested to be parsed (stack exhausted); simplify the query", e);
    }
  }

  /**
   * The database a {@code SHOW DATABASE[S]} command selects.
   *
   * @param name      the name as written, without its backticks, or the name of the parameter it is read from
   * @param parameter whether {@code name} is the name of a parameter ({@code $name}) rather than of a database
   */
  public record ShowDatabaseTarget(String name, boolean parameter) {
  }

  /**
   * Checks that {@code head} is exactly {@code SHOW DATABASE[S]} followed by at most one database name or parameter, which is what the
   * grammar allows in front of the {@code YIELD}/{@code WHERE} tail of that command, and nothing else.
   *
   * @param head the command without its tail
   *
   * @return the database the command selects, or null when it selects none and lists them all
   *
   * @throws CommandParsingException if the text is not that command
   */
  public ShowDatabaseTarget parseShowDatabaseHead(final String head) {
    StatementLengthLimit.checkCypher(database, head);
    final int maxExpressionDepth = ExpressionRewriter.maxExpressionDepth(database);
    final int maxClauses = maxClauses(database);

    try {
      final CypherErrorListener errorListener = new CypherErrorListener(head);
      final Cypher25Lexer lexer = new Cypher25Lexer(CharStreams.fromString(head));
      lexer.removeErrorListeners();
      lexer.addErrorListener(errorListener);

      final CommonTokenStream tokens = new CommonTokenStream(lexer);
      final Cypher25Parser parser = new Cypher25Parser(tokens);
      final Cypher25Parser.ShowCommandContext command = parseInTwoStages(parser, tokens, errorListener, maxExpressionDepth, maxClauses,
          Cypher25Parser::showCommand);

      final Token next = tokens.LT(1);
      if (next.getType() != Token.EOF)
        throw new CommandParsingException(String.format(Locale.ROOT,
            "Unexpected input '%s' at line %d, column %d: SHOW DATABASES takes one database name, then YIELD or WHERE", next.getText(),
            next.getLine(), next.getCharPositionInLine()));

      final Cypher25Parser.ShowDatabaseContext show = command.showDatabase();
      if (show == null)
        throw new CommandParsingException("Not a SHOW DATABASES command: " + head);

      final Cypher25Parser.SymbolicAliasNameOrParameterContext selected = show.symbolicAliasNameOrParameter();
      if (selected == null)
        return null;
      if (selected.parameter() != null)
        return new ShowDatabaseTarget(ParserUtils.stripBackticks(selected.parameter().parameterName().getText()), true);

      final StringBuilder name = new StringBuilder();
      for (final Cypher25Parser.SymbolicNameStringContext segment : selected.symbolicAliasName().symbolicNameString()) {
        if (!name.isEmpty())
          name.append('.');
        name.append(ParserUtils.stripBackticks(segment.getText()));
      }
      return new ShowDatabaseTarget(name.toString(), false);
    } catch (final StackOverflowError e) {
      throw new CommandParsingException("Query is too deeply nested to be parsed (stack exhausted); simplify the query", e);
    }
  }

  /**
   * Runs {@code rule} the way ANTLR recommends for a grammar whose prediction can need the whole input: first in SLL mode with a
   * bail-out error strategy and no error listener, which is linear in the input, then, only when that fails, in full LL mode with the
   * listener that words the error. The generated parser's own default (full LL) takes time that grows with the square of the depth on
   * a searched {@code CASE} nested in a {@code THEN}, where {@code caseExpression} and {@code extendedCaseExpression} share their first
   * token and {@code WHEN} is also a variable name: depth 200 took four seconds to parse, and a depth that was refused still paid for
   * the prediction of the levels before the guard (issue #14148). {@code SQLAntlrParser} parses the same way.
   * <p>
   * A statement SLL accepts has the parse tree LL gives it; one SLL refuses, rightly or by a conflict LL resolves, is parsed again by
   * LL, so every error message and every accepted statement is the one the single LL pass produced. The depth guard is installed per
   * stage, as its counters belong to one pass.
   */
  private static <T> T parseInTwoStages(final Cypher25Parser parser, final CommonTokenStream tokens, final CypherErrorListener listener,
      final int maxExpressionDepth, final int maxClauses, final Function<Cypher25Parser, T> rule) {
    parser.removeErrorListeners();
    parser.removeParseListeners();
    parser.addParseListener(new CypherExpressionDepthGuard(maxExpressionDepth, maxClauses));
    parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
    parser.setErrorHandler(new BailErrorStrategy());
    try {
      return rule.apply(parser);
    } catch (final ParseCancellationException e) {
      tokens.seek(0);
      parser.reset();
      parser.removeParseListeners();
      parser.addParseListener(new CypherExpressionDepthGuard(maxExpressionDepth, maxClauses));
      parser.addErrorListener(listener);
      parser.setErrorHandler(new DefaultErrorStrategy());
      parser.getInterpreter().setPredictionMode(PredictionMode.LL);
      return rule.apply(parser);
    }
  }

  /**
   * Refuses, in one pass over the tokens, a nesting far beyond what the guard accepts, before either parse stage pays for it. {@code CASE}
   * and {@code END} are names as well as keywords (a property, map key, label, parameter or alias), so they count only where they are the
   * keyword (see {@link #isCaseName} and {@link #isEndName}), and an {@code END} closes a level only while a {@code CASE} is open: a
   * statement naming a property {@code case} three hundred times is not nested, and a name {@code end} cannot close a level it did not
   * open.
   */
  private static void checkNestingBeforeParsing(final CommonTokenStream tokens, final int maxExpressionDepth) {
    final int limit = maxExpressionDepth + PRE_CHECK_SLACK;
    // checkDeprecatedSyntax fills the stream only for a query holding '{' or PERIODIC: without this the count read an empty list
    tokens.fill();
    final List<Token> all = tokens.getTokens();
    int depth = 0;
    int openCases = 0;
    int previousType = Token.INVALID_TYPE;
    int beforePreviousType = Token.INVALID_TYPE;
    for (int i = 0; i < all.size(); i++) {
      final Token token = all.get(i);
      if (token.getChannel() != Token.DEFAULT_CHANNEL)
        continue;

      final int type = token.getType();
      switch (type) {
      case Cypher25Lexer.LPAREN, Cypher25Lexer.LBRACKET, Cypher25Lexer.LCURLY -> depth = checkedDepth(depth + 1, limit, maxExpressionDepth);
      case Cypher25Lexer.CASE -> {
        if (!isCaseName(all, i, previousType, beforePreviousType)) {
          depth = checkedDepth(depth + 1, limit, maxExpressionDepth);
          ++openCases;
        }
      }
      case Cypher25Lexer.RPAREN, Cypher25Lexer.RBRACKET, Cypher25Lexer.RCURLY -> depth = Math.max(0, depth - 1);
      case Cypher25Lexer.END -> {
        if (openCases > 0 && !isEndName(previousType, beforePreviousType)) {
          --openCases;
          depth = Math.max(0, depth - 1);
        }
      }
      default -> {
      }
      }
      beforePreviousType = previousType;
      previousType = type;
    }
  }

  private static int checkedDepth(final int depth, final int limit, final int maxExpressionDepth) {
    if (depth > limit)
      throw new CommandParsingException("Expression is too deeply nested (parentheses, list/map literals, function arguments, pattern "
          + "parentheses, subqueries and CASE expressions nested inside one another) - exceeds the maximum allowed depth of "
          + maxExpressionDepth + ". This protects the server against a stack overflow from a pathologically nested or long query; "
          + "raise 'arcadedb.cypher.maxExpressionDepth' if this is a legitimate query.");
    return depth;
  }

  /**
   * Whether the {@code CASE} at {@code index} is a name: a property ({@code n.case}), a parameter ({@code $case}), an alias
   * ({@code AS case}) or a map key ({@code {case: 1}}). A label {@code case} ({@code n:case}) cannot be told from a map value
   * ({@code {a: CASE ...}}) by its neighbours and counts as the keyword, as does a bare variable {@code case}: both can only refuse a
   * statement holding more of them than the depth limit plus the slack.
   */
  private static boolean isCaseName(final List<Token> all, final int index, final int previousType, final int beforePreviousType) {
    if (previousType == Cypher25Lexer.DOT || previousType == Cypher25Lexer.DOLLAR || isAliasKeyword(previousType, beforePreviousType))
      return true;
    for (int i = index + 1; i < all.size(); i++) {
      final Token next = all.get(i);
      if (next.getChannel() == Token.DEFAULT_CHANNEL)
        return next.getType() == Cypher25Lexer.COLON;
    }
    return false;
  }

  /**
   * Whether an {@code END} is a name: a property ({@code n.end}), a parameter ({@code $end}), a label ({@code n:end}), an alias
   * ({@code AS end}) or a map key ({@code {end: 1}}, {@code {a: 1, end: 2}}). The keyword always follows an expression, never one of these
   * tokens, so a following colon says nothing ({@code CASE ... END:Label} is a label predicate).
   */
  private static boolean isEndName(final int previousType, final int beforePreviousType) {
    return switch (previousType) {
      case Cypher25Lexer.DOT, Cypher25Lexer.DOLLAR, Cypher25Lexer.COLON, Cypher25Lexer.LCURLY, Cypher25Lexer.COMMA -> true;
      default -> isAliasKeyword(previousType, beforePreviousType);
    };
  }

  /** Whether an {@code AS} is the alias keyword, not itself a name ({@code m.as}, {@code $as}, a label {@code as}). */
  private static boolean isAliasKeyword(final int previousType, final int beforePreviousType) {
    return previousType == Cypher25Lexer.AS && beforePreviousType != Cypher25Lexer.DOT && beforePreviousType != Cypher25Lexer.DOLLAR
        && beforePreviousType != Cypher25Lexer.COLON;
  }

  private static boolean containsToken(final CommonTokenStream tokens, final int type) {
    for (final Token token : tokens.getTokens())
      if (token.getType() == type)
        return true;
    return false;
  }

  private static void checkUseClauses(final ParseTree root, final String databaseName) {
    // Iterative, so a deeply nested query cannot overflow the stack here
    final ArrayDeque<ParseTree> pending = new ArrayDeque<>();
    pending.push(root);
    while (!pending.isEmpty()) {
      final ParseTree node = pending.pop();
      if (node instanceof Cypher25Parser.UseClauseContext use) {
        final String graph = CypherASTBuilder.useGraphName(use);
        if (!graph.equals(databaseName))
          throw new FeatureNotImplementedException("USE " + graph + " is not supported; a query can only USE "
              + "the database it runs against ('" + databaseName + "')");
        continue;
      }
      for (int i = 0; i < node.getChildCount(); i++)
        pending.push(node.getChild(i));
    }
  }

  /**
   * What refuses a statement whose {@code EXISTS}, {@code COUNT} or {@code COLLECT} body holds no update clause but names a
   * function or a procedure no built-in answers (issue #13808). A name nothing answers in this database is reported as the
   * unknown function or procedure it is, as it is outside a subquery. A name that resolves is a user-defined function, whose
   * body may write (issue #6418): the body keeps the refusal of an update clause.
   * <p>
   * The function names are read off the whole statement, in the order they are written, so the first unknown one is
   * reported wherever it is. With no database (a syntax-only parse) nothing can be resolved and the refusal stands.
   */
  private CommandParsingException unknownNameOrRefusal(final UnconfirmedSubqueryCallException refusal,
      final Cypher25Parser.StatementContext statementContext) {
    if (database != null)
      // throws when a name does not resolve
      OpenCypherQueryEngine.checkCalledNamesResolve(collectNamespacedFunctionCalls(statementContext), refusal.getBody(),
          database);
    return new CommandParsingException(refusal.getMessage());
  }

  private static int maxClauses(final Database database) {
    final int configured = database == null ?
        GlobalConfiguration.CYPHER_MAX_CLAUSES.getValueAsInteger() :
        database.getConfiguration().getValueAsInteger(GlobalConfiguration.CYPHER_MAX_CLAUSES);
    // A limit below 1 would reject every query: fall back to the default instead
    return configured < 1 ? (Integer) GlobalConfiguration.CYPHER_MAX_CLAUSES.getDefValue() : configured;
  }

  /**
   * The namespaced function calls of the query that no built-in function answers, in their written spelling and without
   * duplicates (see {@link ParsedQuery#namespacedFunctionCalls()}). A name some built-in answers, the APOC aliases included,
   * is dropped here, once per parse, so the check before each execution only pays for the names that can be user-defined.
   * A {@code sql.} name and a dotted SQL function are kept: the SQL function factory is open to registration at run time.
   * <p>
   * Read off the parse tree, not the AST: the AST builder simplifies a predicate such as {@code true OR apoc.nope.f(n)} to
   * {@code true}, which would drop the call before it is checked, and the tree also holds every branch and condition of a
   * conditional query. Iterative, so a deeply nested query cannot overflow the stack here.
   */
  private static List<String> collectNamespacedFunctionCalls(final ParseTree root) {
    Set<String> names = null;
    final ArrayDeque<ParseTree> pending = new ArrayDeque<>();
    pending.push(root);
    while (!pending.isEmpty()) {
      final ParseTree node = pending.pop();
      if (node instanceof Cypher25Parser.FunctionInvocationContext call) {
        final Cypher25Parser.FunctionNameContext functionName = call.functionName();
        if (!functionName.namespace().symbolicNameString().isEmpty()) {
          final String name = ParserUtils.qualifiedName(functionName.namespace(), functionName.symbolicNameString());
          final String folded = name.toLowerCase(Locale.ROOT);
          if (!CypherFunctionRegistry.hasFunction(folded) && !CypherBuiltinFunctions.isBuiltin(folded)) {
            if (names == null)
              names = new LinkedHashSet<>();
            names.add(name);
          }
        }
      }
      for (int i = node.getChildCount() - 1; i >= 0; i--)
        pending.push(node.getChild(i));
    }
    return names == null ? List.of() : List.copyOf(names);
  }

  /**
   * Collects the name of every parameter the query references, walking the parse tree for
   * {@code parameterName} nodes.
   * <p>
   * Reading them off the tree rather than the query text is what makes the set exact: a {@code $name}
   * inside a string literal or a comment never becomes a node, and one written inside an inline property
   * map, a subquery block or a SKIP/LIMIT does. Backticks are stripped so the name matches the key a
   * caller binds.
   * <p>
   * The one parameter position that is a definition rather than a use is the target of
   * {@code SESSION SET $name = <expression>}, which binds the name for the rest of the session; it is
   * skipped, while the value expression on the right is still scanned.
   * <p>
   * The walk is skipped entirely for a query with no {@code $} anywhere in its text (issue #8132). The grammar
   * spells a parameter {@code DOLLAR parameterName}, so no {@code $} means no {@code parameterName} node can
   * exist, and this turns a full parse-tree traversal - paid on every parse of a query text the statement cache
   * has not seen - into one {@code indexOf}. The check only ever errs towards doing the walk: a {@code $} inside
   * a string literal or a comment makes it run and find nothing, which is the same answer it always gave.
   */
  private static Set<String> collectParameterNames(final ParseTree tree, final String query) {
    if (query.indexOf('$') < 0)
      return Set.of();

    final Set<String> names = new LinkedHashSet<>();
    collectParameterNames(tree, names);
    return names.isEmpty() ? Set.of() : Collections.unmodifiableSet(names);
  }

  private static void collectParameterNames(final ParseTree node, final Set<String> names) {
    if (node instanceof Cypher25Parser.ParameterNameContext) {
      names.add(CypherASTBuilder.stripBackticks(node.getText()));
      return;
    }
    for (int i = 0; i < node.getChildCount(); i++) {
      final ParseTree child = node.getChild(i);
      if (node instanceof Cypher25Parser.SessionCommandContext && child instanceof Cypher25Parser.ParameterContext)
        continue;
      collectParameterNames(child, names);
    }
  }

  // A legacy named parameter name (the required leading letter/underscore also excludes purely numeric
  // braces, so quantified-path-pattern quantifiers '{n}'/'{n,m}' are never mistaken for one).
  private static final Pattern PARAM_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  // Operator/punctuation tokens after which a '{...}' begins a value, never a map projection (which must
  // attach to a variable). Restricting the legacy-'{name}' check to these positions guarantees we never
  // flag a real map projection - including 'type{name}', where the projected-on variable is a keyword
  // token (NAME, TYPE, ... are legal variable names) and so is indistinguishable from a clause keyword.
  // The cost is only a false negative (a legacy param after a keyword like IN/RETURN yields the generic
  // parser error instead of the hint), which is harmless. RBRACKET ('a[i]{p}') and COLON ('{k: {p}}')
  // are included as value positions even though those shapes are otherwise invalid anyway.
  private static final Set<Integer> VALUE_PREFIX_TOKENS = Set.of(
      Cypher25Lexer.EQ, Cypher25Lexer.NEQ, Cypher25Lexer.INVALID_NEQ, Cypher25Lexer.LT, Cypher25Lexer.GT,
      Cypher25Lexer.LE, Cypher25Lexer.GE, Cypher25Lexer.PLUS, Cypher25Lexer.MINUS, Cypher25Lexer.TIMES,
      Cypher25Lexer.DIVIDE, Cypher25Lexer.POW, Cypher25Lexer.PERCENT, Cypher25Lexer.PLUSEQUAL, Cypher25Lexer.DOUBLEBAR,
      Cypher25Lexer.COMMA, Cypher25Lexer.LPAREN, Cypher25Lexer.LBRACKET, Cypher25Lexer.RBRACKET, Cypher25Lexer.COLON);

  /**
   * Rejects deprecated syntax removed under ISO/IEC 39075 (GQL) / Cypher 25 with a hint at the supported
   * replacement: {@code PERIODIC COMMIT} (use {@code CALL { ... } IN TRANSACTIONS}) and legacy
   * {@code {param}} (use {@code $param}). Scans {@code tokens} on the default channel, so occurrences
   * inside string literals or comments are never matched.
   */
  private static void checkDeprecatedSyntax(final String query, final CommonTokenStream tokens) {
    // Allocation-free pre-filter: neither deprecated form is possible without a '{' or the word PERIODIC,
    // so the token walk is skipped for the vast majority of queries.
    if (query.indexOf('{') < 0 && !StringUtils.containsIgnoreCase(query, "PERIODIC"))
      return;

    tokens.fill(); // the parser reuses this same fully-buffered stream

    // Sliding window of the three most recent default-channel tokens: t1 is the immediate predecessor of
    // the current token, t2 the one before it, t3 the one before that. No intermediate list is allocated.
    Token t3 = null, t2 = null, t1 = null;
    for (final Token tok : tokens.getTokens()) {
      if (tok.getChannel() != Token.DEFAULT_CHANNEL || tok.getType() == Token.EOF)
        continue;

      if (t1 != null && "PERIODIC".equalsIgnoreCase(t1.getText()) && "COMMIT".equalsIgnoreCase(tok.getText()))
        throw new CommandParsingException(
            "Deprecated syntax: 'PERIODIC COMMIT' is no longer supported. Use 'CALL { ... } IN TRANSACTIONS [OF n ROWS]' instead");

      // legacy '{name}': t2='{', t1=name, tok='}', preceded (t3) by a value operator/punctuation
      if (tok.getType() == Cypher25Lexer.RCURLY
          && t2 != null && t2.getType() == Cypher25Lexer.LCURLY
          && t1 != null && PARAM_NAME.matcher(t1.getText()).matches()
          && t3 != null && VALUE_PREFIX_TOKENS.contains(t3.getType())) {
        final String name = t1.getText();
        throw new CommandParsingException(
            "Deprecated syntax: legacy parameter '{" + name + "}' is no longer supported. Use '$" + name + "' instead");
      }

      t3 = t2;
      t2 = t1;
      t1 = tok;
    }
  }

}
