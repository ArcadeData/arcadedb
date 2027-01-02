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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.Document;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredExistenceChecks;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.ExistingRecordsCheck;
import com.arcadedb.database.IsolationLevels;
import com.arcadedb.database.Record;
import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParameterMissingException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.ConstraintDropFailedException;
import com.arcadedb.exception.EquivalentIndexException;
import com.arcadedb.exception.IndexDropFailedException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphTraversalProviderRegistry.ViewsPassedOver;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.QuerySession;
import com.arcadedb.query.literal.LiteralParameterizer.Lookup;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.ConditionalStatement;
import com.arcadedb.query.opencypher.ast.CypherAdminStatement;
import com.arcadedb.query.opencypher.ast.CypherDDLStatement;
import com.arcadedb.query.opencypher.ast.CypherShowRoutinesStatement;
import com.arcadedb.query.opencypher.ast.CypherShowSchemaStatement;
import com.arcadedb.query.opencypher.ast.CypherTypeName;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.IsTypedExpression;
import com.arcadedb.query.opencypher.planner.KnownLabels;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.opencypher.ast.CypherSessionStatement;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.CypherTransactionStatement;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.OpenCypherExplainExecutionPlan;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser.ParsedQuery;
import com.arcadedb.query.opencypher.parser.ReturnScope;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.planner.ReadPatternTypes;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.DDLExecutionPlan;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.ExplainResultSet;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalProperty;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.MultiTypeIndexes;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeFullTextIndexBuilder;
import com.arcadedb.schema.TypeIndexBuilder;
import com.arcadedb.schema.TypeLSMVectorIndexBuilder;
import com.arcadedb.security.LocalSourceAccess;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.VectorUtils;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import java.math.BigDecimal;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Level;

/**
 * Native OpenCypher query engine for ArcadeDB.
 * Implements direct Cypher query execution using ANTLR4 grammar-based parser.
 */
public class OpenCypherQueryEngine implements QueryEngine {
  public static final String ENGINE_NAME = "opencypher";

  // Shared stateless components - thread-safe and reusable
  private static final DefaultSQLFunctionFactory SQL_FUNCTION_FACTORY = DefaultSQLFunctionFactory.getInstance();
  private static final CypherFunctionFactory CYPHER_FUNCTION_FACTORY = new CypherFunctionFactory(SQL_FUNCTION_FACTORY);
  private static final ExpressionEvaluator EXPRESSION_EVALUATOR = new ExpressionEvaluator(CYPHER_FUNCTION_FACTORY);
  /**
   * Plan-cache key prefixes of the branches of a conditional query: {@code "\0WHEN#<i>\0<query>"} and
   * {@code "\0ELSE\0<query>"}. The NUL inside the key is refused by the lexer outside a string literal, so no query text
   * that plans can be equal to a key.
   */
  public static final String WHEN_BRANCH_KEY_PREFIX = "\u0000WHEN#";
  public static final String ELSE_BRANCH_KEY_PREFIX = "\u0000ELSE\u0000";

  /** The plan text of an EXPLAIN of a statement that is run directly, around the kind of the command (issue #13927). */
  private static final String EXPLAIN_COMMAND_HEADER       = "OpenCypher Query Plan\n=====================\n";
  private static final String EXPLAIN_COMMAND_NOT_EXECUTED = "\nThe command is described, not executed: EXPLAIN runs nothing.\n";

  /** The plan keywords the engine strips before parsing; both are 7 characters long. */
  public static final  String EXPLAIN             = "EXPLAIN";
  public static final  String PROFILE             = "PROFILE";
  private static final int    PLAN_KEYWORD_LENGTH = 7;

  /** Columns of {@code SHOW USERS} and {@code SHOW CURRENT USER}. */
  private static final List<String> USER_COLUMNS = List.of("user", "databases");

  private final DatabaseInternal database;

  protected OpenCypherQueryEngine(final DatabaseInternal database) {
    this.database = database;
  }

  @Override
  public String getLanguage() {
    return ENGINE_NAME;
  }

  @Override
  public AnalyzedQuery analyze(final String query) {
    try {
      // EXPLAIN/PROFILE are prefixes the query()/command() paths strip before parsing, so the grammar never sees them.
      // PROFILE executes what it wraps, so it is classified exactly as the wrapped statement; EXPLAIN only plans, so
      // it stays idempotent while still reporting the wrapped statement's operation types (issue #9313), unless planning
      // evaluates a call to a function that is not confirmed to be a built-in one (see isPlanOnly()).
      final String stripped = stripLeadingComments(query);
      final boolean explain = startsWithPlanKeyword(stripped, EXPLAIN);
      final String actual = explain || startsWithPlanKeyword(stripped, PROFILE) ?
          wrappedByPlanKeyword(stripped) :
          stripCypherPreparser(query);

      // Use statement cache to avoid re-parsing
      // The same lookup the execution makes, so the literals of the text are extracted the same way and the cache holds one
      // entry for both (issue #8307)
      final CypherStatement statement = database.getCypherStatementCache().getParameterized(actual).statement().statement();

      // A replica hands the statement over to the leader after this analysis, and the leader cannot tell that a function or a
      // trigger issued it: refused here, while it is known
      if (!explain && statement instanceof CypherAdminStatement admin && managesUsers(admin))
        checkNotInUserCode();

      return new AnalyzedQuery() {
        @Override
        public boolean isIdempotent() {
          return statement.isReadOnly() || isPlanOnly(explain, statement);
        }

        @Override
        public boolean isDDL() {
          // A CALL of a schema-changing procedure is the Cypher spelling of a SQL DDL statement (issue #11438)
          return statement instanceof CypherDDLStatement || statement.hasSchemaProcedureCall();
        }

        /**
         * START TRANSACTION, COMMIT and ROLLBACK (issue #12232), also behind EXPLAIN or PROFILE: command() runs a transaction
         * control whichever prefix it carries. A level the engine cannot provide is left to the execution, which refuses it with
         * its own words (issue #10386).
         */
        @Override
        public boolean isTransactionControl() {
          if (!(statement instanceof CypherTransactionStatement transaction))
            return false;
          if (transaction.getIsolationLevel() == null)
            return true;
          try {
            IsolationLevels.parse(transaction.getIsolationLevel().toUpperCase(Locale.ENGLISH));
            return true;
          } catch (final IllegalArgumentException e) {
            return false;
          }
        }

        @Override
        public Set<OperationType> getOperationTypes() {
          // Every write the statement can run is read from the whole clause tree: what a subquery, a FOREACH body, a union branch or
          // a statement a procedure runs from its arguments writes counts as what the top-level clauses write. A schema-changing
          // procedure is a SCHEMA operation as its SQL statement is, and user management is ADMIN (issue #11438)
          return statement.getOperationTypes();
        }
      };
    } catch (final CommandParsingException e) {
      // The parser's own exception carries its kind (a CommandSemanticException is an undefined variable, not a syntax error) and
      // its reason: a wrapper would hide both from every caller that analyzes before executing (an HA follower, apoc.do.when), as
      // the execution path does not (issue #11785). GremlinQueryEngine.analyze() rethrows it the same way
      e.setCompiledStatement(query);
      throw e;
    } catch (final UnknownProcedureException e) {
      // The procedure a refused subquery body names, which nothing answers: it keeps its kind too, as the execution reports it
      // (issue #13808)
      e.setCompiledStatement(query);
      throw e;
    } catch (final SecurityException e) {
      throw e;
    } catch (final Exception e) {
      throw new CommandParsingException("Error analyzing Cypher query: " + query, e);
    }
  }

  /**
   * Free, and that is why Cypher can answer it (issue #6324, item 5): the parse is a {@code CypherStatementCache}
   * lookup that the execution about to follow repeats with the same key - the same argument that lets SQL answer.
   * <p>
   * Before this, {@code CREATE INDEX} dispatched with {@code awaitResponse=false} worked in SQL and was refused in
   * Cypher, because the routing was SQL's private knowledge. The four Cypher DDL statements -
   * {@code CREATE}/{@code DROP INDEX} and {@code CREATE}/{@code DROP CONSTRAINT} - are exactly the ones that reach
   * the index builder, and so exactly the ones that have to run off the async workers.
   */
  @Override
  public DDLClassification classifyDDL(final String query) {
    return database.getCypherStatementCache().getParameterized(stripCypherPreparser(query)).statement().statement()
        instanceof CypherDDLStatement ? DDLClassification.DDL : DDLClassification.NOT_DDL;
  }

  @Override
  public ResultSet query(final String query, final ContextConfiguration configuration, final Map<String, Object> parameters) {
    try {
      // Check for EXPLAIN or PROFILE prefix
      String actualQuery = stripLeadingComments(query);
      boolean explain = false;
      boolean profile = false;

      if (startsWithPlanKeyword(actualQuery, EXPLAIN)) {
        explain = true;
        actualQuery = wrappedByPlanKeyword(actualQuery);
      } else if (startsWithPlanKeyword(actualQuery, PROFILE)) {
        profile = true;
        actualQuery = wrappedByPlanKeyword(actualQuery);
      }

      final boolean timeExecution = asksForTimedExecution(parameters);

      // Use statement cache to avoid re-parsing. Carries the parameter names the query references, so the
      // check below costs no extra lookup. The literals of the text may come back extracted into parameters (issue #8307):
      // they are bound with the caller's, and the plan is cached under the key they were extracted into. EXPLAIN and PROFILE
      // plan the text as written, as SQL's do: their plans are never cached, and they show the values the caller wrote.
      // The names a function or a procedure call needs are resolved before the idempotency refusal below, which a call of a name
      // nothing answers would otherwise trip first (issue #13564)
      final Lookup<ParsedQuery> lookup = compile(query, actualQuery, explain || profile);
      final ParsedQuery parsed = lookup.statement();
      final CypherStatement statement = parsed.statement();

      // Make any session parameters (SESSION SET) visible to this query as $name.
      final QuerySession session = currentQuerySession();
      final Map<String, Object> effectiveParameters = lookup.mergeParameters(QuerySession.mergeParameters(
          session != null ? session.getParameters() : null, parameters));

      // EXPLAIN never executes the query, so it is also the one mode that tolerates unbound parameters:
      // Neo4j reports them as a notification there instead of failing, which is what makes EXPLAIN usable
      // for inspecting a plan before the values are known.
      if (!explain)
        checkParametersAreBound(parsed.parameters(), effectiveParameters);

      // EXPLAIN does not execute the underlying query, so the idempotency rule does not apply to what it only plans. PROFILE
      // does execute it, so a write under PROFILE is refused here exactly like the bare write (issue #9313); Studio and the
      // command path (database.command) are where a profiled write is legitimate (issue #4366). The EXPLAIN of a statement
      // whose planning evaluates a function that is not confirmed to be a built-in one is refused as the bare statement is.
      if (!statement.isReadOnly() && !isPlanOnly(explain, statement)) {
        // A CALL of a name nothing answers, which makes some statements a possible write, was reported above already
        throw new QueryNotIdempotentException("Query '" + query + "' is not idempotent");
      }

      // SHOW/TERMINATE TRANSACTIONS read no data and are answered by the server's registry, not by a plan (issue #9689)
      if (!explain && statement instanceof CypherAdminStatement admin && admin.isTransactionsCommand())
        return executeAdmin(admin, actualQuery, effectiveParameters);

      // An EXPLAIN of a statement that is run directly, not planned, describes it and runs nothing, as in Neo4j (issue #13927)
      if (explain && isRunWithoutPlan(statement))
        return explainCommandOnly(statement);

      // SHOW CONSTRAINTS / SHOW INDEXES are answered from the schema (issue #9706)
      if (!explain && statement instanceof CypherShowSchemaStatement show)
        return CypherSchemaCommands.execute(database, show, actualQuery, effectiveParameters);

      // SHOW PROCEDURES / SHOW FUNCTIONS are answered from the registries (issue #13541)
      if (!explain && statement instanceof CypherShowRoutinesStatement show)
        return CypherRoutineCommands.execute(database, show, actualQuery, effectiveParameters);

      return execute(planCacheKey(lookup), statement, configuration, effectiveParameters, explain, profile, timeExecution);
    } catch (final QueryNotIdempotentException | CommandExecutionException | CommandParsingException | SecurityException
             | NeedRetryException e) {
      // A NeedRetryException keeps its type: Database.transaction(..., retries) retries on it, and SQL lets it through (#9487)
      throw e;
    } catch (final Exception e) {
      throw new CommandExecutionException("Error executing Cypher query: " + query, e);
    }
  }

  @Override
  public ResultSet query(final String query, final ContextConfiguration configuration, final Object... parameters) {
    return query(query, configuration, convertPositionalParameters(parameters));
  }

  /**
   * Compiles the statement before anything of it runs: the parse, and the names its calls need to resolve. A failure here is the
   * refusal of the text the caller sent, and it is marked as such ({@link ArcadeDBException#setCompiledStatement}, issue #15765):
   * what it says is built from that text and from the names of the server's functions and procedures, so a surface that conceals
   * the engine's text in production mode may answer it in full. Nothing raised later, while the statement runs, is marked.
   *
   * @param query       the text as the caller gave it, which a refusal remembers
   * @param actualQuery the text the parser sees: without the comments and the {@code EXPLAIN} or {@code PROFILE} in front of it
   * @param asWritten   whether the literals stay in the statement ({@code EXPLAIN} and {@code PROFILE} plan the text as written)
   */
  private Lookup<ParsedQuery> compile(final String query, final String actualQuery, final boolean asWritten) {
    try {
      final Lookup<ParsedQuery> lookup = asWritten ?
          database.getCypherStatementCache().getAsWritten(actualQuery) :
          database.getCypherStatementCache().getParameterized(actualQuery);
      final ParsedQuery parsed = lookup.statement();
      // A namespaced function no built-in answers is refused before anything runs, as an unknown plain one is at parse time
      // (issue #11115)
      CYPHER_FUNCTION_FACTORY.checkNamespacedFunctionsResolve(parsed.namespacedFunctionCalls(), database);
      // A procedure no registry answers is refused when the statement is planned, whether or not a row reaches the CALL: Neo4j
      // resolves the name while it plans. EXPLAIN never runs the statement (issue #13721), and a misspelt name after a MATCH that
      // finds nothing otherwise reads as "no data" (issue #13919). The names were collected once at parse time
      CYPHER_FUNCTION_FACTORY.checkCalledProceduresResolve(parsed.calledProcedures(), database);
      return lookup;
    } catch (final CommandParsingException | UnknownFunctionException e) {
      e.setCompiledStatement(query);
      throw e;
    }
  }

  /**
   * Whether the statement is one {@link #command} hands to an executor of its own in place of the planner: a schema command
   * (CREATE/DROP INDEX and CONSTRAINT), a user or transactions command, a SESSION statement, SHOW INDEXES/CONSTRAINTS, SHOW
   * PROCEDURES/FUNCTIONS. The
   * planner has no steps for any of them, so their EXPLAIN is answered by {@link #explainCommandOnly} before the dispatch,
   * which would run them. A transaction control is not one of them: command() runs it whichever prefix it carries, and
   * {@link #analyze} says so (issue #12232).
   */
  private static boolean isRunWithoutPlan(final CypherStatement statement) {
    return statement instanceof CypherDDLStatement || statement instanceof CypherAdminStatement
        || statement instanceof CypherSessionStatement || statement instanceof CypherShowSchemaStatement
        || statement instanceof CypherShowRoutinesStatement;
  }

  /**
   * The plan of an EXPLAIN of a statement that is run directly (see {@link #isRunWithoutPlan}): the command, and the fact that
   * nothing was executed. The statement is not handed to the executor that would run it, and the plan names its kind only: none
   * of its arguments, so no password of a user command.
   */
  private static ResultSet explainCommandOnly(final CypherStatement statement) {
    final String command;
    if (statement instanceof CypherDDLStatement ddl)
      command = "DDL " + ddl.getKind();
    else if (statement instanceof CypherAdminStatement admin)
      command = "ADMIN " + admin.getKind();
    else if (statement instanceof CypherSessionStatement session)
      command = "SESSION " + session.getKind();
    else if (statement instanceof CypherShowRoutinesStatement routines)
      command = "SHOW " + routines.getKind();
    else
      command = "SHOW " + ((CypherShowSchemaStatement) statement).getKind();
    return new ExplainResultSet(new OpenCypherExplainExecutionPlan(EXPLAIN_COMMAND_HEADER + command + EXPLAIN_COMMAND_NOT_EXECUTED));
  }

  /**
   * Whether the statement is only planned, so it is answered as a read whatever it wraps: an EXPLAIN builds the steps of the
   * statement and runs none of them. Building them still evaluates the expressions the steps need up front (SKIP, LIMIT, the
   * top-K bound of an ORDER BY, the conditions of a conditional query), so a statement calling a function that is not confirmed
   * to be a built-in one, which can be a {@code DEFINE FUNCTION} body, runs it while it is planned and is classified as it is
   * when run (issue #6418). The answer is deliberately conservative: a call anywhere in the statement counts, not only one in
   * the expressions evaluated up front, so that no shape of the statement has to be modelled here.
   */
  private static boolean isPlanOnly(final boolean explain, final CypherStatement statement) {
    return explain && !statement.hasUnconfirmedFunctionCall();
  }

  /**
   * Refuses a statement that calls a namespaced function or a procedure nothing answers, with the error the execution answers:
   * an unknown function (a syntax error, issue #11115) or an unknown procedure. For a caller that is about to refuse the
   * statement as a write without executing it, such as Bolt in READ access mode: a dotted name no built-in answers counts as a
   * possible write, since it can be a user-defined function (issue #6418), and the refusal would name a write where the mistake
   * is the name (issue #13564). A statement whose names all resolve passes, whatever it writes.
   * <p>
   * The refusal is one of the compilation of {@code statement} ({@link ArcadeDBException#setCompiledStatement}, issue #15765).
   *
   * @param statement the text the caller gave the engine, which a refusal remembers
   */
  public static void checkCalledNamesResolve(final ParsedQuery parsed, final Database database, final String statement) {
    try {
      CYPHER_FUNCTION_FACTORY.checkNamespacedFunctionsResolve(parsed.namespacedFunctionCalls(), database);
      CYPHER_FUNCTION_FACTORY.checkCalledProceduresResolve(parsed.calledProcedures(), database);
    } catch (final CommandParsingException | UnknownFunctionException e) {
      e.setCompiledStatement(statement);
      throw e;
    }
  }

  /**
   * The same for a statement that is not a whole parsed query, such as the body of an {@code EXISTS}, {@code COUNT} or
   * {@code COLLECT} subquery the parse is about to refuse as a possible write (issue #13808).
   *
   * @param namespacedFunctionCalls the namespaced function calls no built-in answers, as written
   * @param statement               the statement whose {@code CALL} clauses must resolve, nested ones included
   */
  public static void checkCalledNamesResolve(final List<String> namespacedFunctionCalls, final CypherStatement statement,
      final Database database) {
    CYPHER_FUNCTION_FACTORY.checkNamespacedFunctionsResolve(namespacedFunctionCalls, database);
    CYPHER_FUNCTION_FACTORY.checkCalledProceduresResolve(statement, database);
  }

  /**
   * Trims the query and removes what precedes the first token of the statement: line and block comments, and Neo4j's
   * {@code CYPHER [version] [option=value ...]} preparser prefix, so a commented EXPLAIN or PROFILE statement is still recognised
   * by its prefix and a statement sent as {@code CYPHER 5 MATCH ...} (what the Neo4j drivers' consumers, such as
   * {@code @neo4j/graphql}, send) parses as the statement it prefixes.
   */
  public static String stripLeadingComments(final String query) {
    final int start = skipWhitespaceAndComments(query, 0);
    return query.substring(skipCypherPreparser(query, start)).trim();
  }

  /**
   * Removes Neo4j's {@code CYPHER [version] [option=value ...]} preparser prefix, the text that selects the Cypher version and the
   * planner options of the statement that follows it (e.g. {@code CYPHER 5}, {@code CYPHER 25 runtime=slotted}), and the
   * whitespace and comments that follow it. ArcadeDB has a single Cypher dialect and no planner options, so the prefix selects
   * nothing and is dropped. Returns the query itself, with no copy, when it carries no such prefix.
   */
  public static String stripCypherPreparser(final String query) {
    if (query == null)
      return null;
    final int start = skipWhitespaceAndComments(query, 0);
    final int body = skipCypherPreparser(query, start);
    return body == start ? query : query.substring(body);
  }

  /**
   * Whether {@code statement}, already past its leading comments and preparser prefix ({@link #stripLeadingComments}), starts with
   * the plan keyword {@code EXPLAIN} or {@code PROFILE} given, in any case, as a whole word: followed by whitespace of any kind or
   * by a comment, as Neo4j reads it and as its manual writes it, on a line of its own (issue #14355). Only a plain space used to be
   * recognised. The whitespace is the lexer's, which also counts the no-break spaces and the next line character.
   */
  public static boolean startsWithPlanKeyword(final String statement, final String keyword) {
    final int length = keyword.length();
    if (statement.length() <= length || !statement.regionMatches(true, 0, keyword, 0, length))
      return false;
    final char next = statement.charAt(length);
    return Character.isWhitespace(next) || Character.isSpaceChar(next) || next == '\u0085' || startsComment(statement, length);
  }

  /**
   * The statement an {@code EXPLAIN} or a {@code PROFILE} wraps: what follows the 7 characters of the keyword, without the
   * preparser prefix Neo4j accepts there too ({@code EXPLAIN CYPHER 5 MATCH ...}).
   */
  public static String wrappedByPlanKeyword(final String planStatement) {
    return stripCypherPreparser(planStatement.substring(PLAN_KEYWORD_LENGTH)).trim();
  }

  /** Whether a line or a block comment starts at {@code i}. */
  private static boolean startsComment(final String query, final int i) {
    if (i + 1 >= query.length() || query.charAt(i) != '/')
      return false;
    final char next = query.charAt(i + 1);
    return next == '/' || next == '*';
  }

  /** The index of the first character that is neither whitespace nor part of a line or block comment, from {@code from}. */
  private static int skipWhitespaceAndComments(final String query, final int from) {
    int i = from;
    final int len = query.length();
    while (i < len) {
      final char c = query.charAt(i);
      if (Character.isWhitespace(c))
        i++;
      else if (c == '/' && i + 1 < len && query.charAt(i + 1) == '/') {
        // a line comment ends at \n or at a bare \r
        i += 2;
        while (i < len && query.charAt(i) != '\n' && query.charAt(i) != '\r')
          i++;
      } else if (c == '/' && i + 1 < len && query.charAt(i + 1) == '*') {
        final int end = query.indexOf("*/", i + 2);
        if (end < 0)
          break;
        i = end + 2;
      } else
        break;
    }
    return i;
  }

  /**
   * The index at which the statement starts after the {@code CYPHER [version] [option=value ...]} prefixes that begin at
   * {@code from}, or {@code from} when the text there is not such a prefix. Neo4j accepts several in a row, and
   * {@code @neo4j/graphql} sends two when it is given planner options ({@code CYPHER 5\nCYPHER runtime=interpreted\n...}).
   * Whitespace and comments may separate every token of it, the {@code =} of an option included ({@code runtime = slotted}), as
   * in Neo4j, and a comment ends a token as whitespace does: none is needed between {@code CYPHER}, or the value of an option,
   * and the comment that follows it.
   * The version is the number right after {@code CYPHER}; a word that is not followed by {@code =} is the first word of the
   * statement (or of the next prefix). Examples: {@code CYPHER 5}, {@code CYPHER 25 runtime=slotted planner=cost},
   * {@code CYPHER 5 CYPHER runtime=interpreted}.
   */
  private static int skipCypherPreparser(final String query, final int from) {
    final int len = query.length();
    int start = from;
    while (query.regionMatches(true, start, "CYPHER", 0, 6) && start + 6 < len
        && (Character.isWhitespace(query.charAt(start + 6)) || startsComment(query, start + 6))) {
      int i = skipWhitespaceAndComments(query, start + 6);
      // the Cypher version: a statement can never start with a number, so a number here is the version
      int end = i;
      while (end < len && (Character.isDigit(query.charAt(end)) || query.charAt(end) == '.'))
        end++;
      if (end > i)
        i = skipWhitespaceAndComments(query, end);
      // the options: name = value
      while (true) {
        int nameEnd = i;
        while (nameEnd < len && (Character.isLetterOrDigit(query.charAt(nameEnd)) || query.charAt(nameEnd) == '_'))
          nameEnd++;
        final int equals = skipWhitespaceAndComments(query, nameEnd);
        if (nameEnd == i || equals >= len || query.charAt(equals) != '=')
          break;
        final int value = skipWhitespaceAndComments(query, equals + 1);
        int valueEnd = value;
        while (valueEnd < len && !Character.isWhitespace(query.charAt(valueEnd)) && !startsComment(query, valueEnd))
          valueEnd++;
        if (valueEnd == value)
          break;
        i = skipWhitespaceAndComments(query, valueEnd);
      }
      start = i;
    }
    return start;
  }

  /**
   * The columns a statement declares, in order, named as a row of it names them, for a caller that has to announce the columns
   * of a result with no row to read them from: Neo4j reports the declared columns of a zero-row result, and a Bolt client reads
   * its keys from them (issues #11386, #11543). Looked up as the execution looks the statement up (as written under EXPLAIN
   * and PROFILE, with the literals extracted otherwise), so an unaliased item is named as the rows of that execution name it,
   * and the parse is the cached one.
   * <p>
   * The columns are the RETURN items; for {@code RETURN *} the variables in scope at the RETURN sorted by name, as Neo4j sorts
   * them and as a row of it carries them (issue #11557), followed by any item written after the star; for a standalone
   * {@code CALL} the fields it yields (its YIELD items, or every output of the procedure under {@code YIELD *} or no YIELD).
   * <p>
   * A {@code RETURN *} reached through a {@code CALL { ... }} subquery that itself returns {@code *} declares the names of the
   * body's own {@code RETURN *} scope too (issue #11571).
   *
   * @return the column names, or {@code null} when the statement does not fix them without running: no RETURN and no
   * standalone CALL (a write), or a CALL without an explicit YIELD of a name the procedure registry does not know - a
   * {@code DEFINE FUNCTION}, a Cypher or SQL function, which answer a row named by the value they return ({@code value}
   * for a scalar, the keys of a map), so no signature fixes their columns before they run
   */
  public static List<String> declaredColumns(final DatabaseInternal database, final String query) {
    if (query == null)
      return null;
    String actual = stripLeadingComments(query);
    final boolean explain = startsWithPlanKeyword(actual, EXPLAIN);
    final boolean profile = !explain && startsWithPlanKeyword(actual, PROFILE);
    if (explain || profile)
      actual = wrappedByPlanKeyword(actual);

    final CypherStatement statement = (explain || profile ?
        database.getCypherStatementCache().getAsWritten(actual) :
        database.getCypherStatementCache().getParameterized(actual)).statement().statement();
    return ReturnScope.declaredColumns(statement);
  }

  @Override
  public ResultSet command(final String query, final ContextConfiguration configuration, final Map<String, Object> parameters) {
    try {
      // Check for EXPLAIN or PROFILE prefix
      String actualQuery = stripLeadingComments(query);
      boolean explain = false;
      boolean profile = false;

      if (startsWithPlanKeyword(actualQuery, EXPLAIN)) {
        explain = true;
        actualQuery = wrappedByPlanKeyword(actualQuery);
      } else if (startsWithPlanKeyword(actualQuery, PROFILE)) {
        profile = true;
        actualQuery = wrappedByPlanKeyword(actualQuery);
      }

      final boolean timeExecution = asksForTimedExecution(parameters);

      // Use statement cache to avoid re-parsing. Carries the parameter names the query references, so the
      // check below costs no extra lookup. The literals of the text may come back extracted into parameters (issue #8307):
      // they are bound with the caller's, and the plan is cached under the key they were extracted into. EXPLAIN and PROFILE
      // plan the text as written, as SQL's do: their plans are never cached, and they show the values the caller wrote.
      // Nothing of the statement runs before its names are resolved, so no write is made before a refusal
      final Lookup<ParsedQuery> lookup = compile(query, actualQuery, explain || profile);
      final ParsedQuery parsed = lookup.statement();
      final CypherStatement statement = parsed.statement();

      // Make any session parameters (SESSION SET) visible to this command as $name. Resolve the session
      // once and thread it to the merge, the parameter check and executeSession (avoids repeated
      // thread-context lookups). Done before the direct-dispatch statements below so that every path
      // through this method - DDL, admin, transaction control, session and the planner pipeline - checks
      // the parameters the same way.
      final QuerySession session = currentQuerySession();
      final Map<String, Object> effectiveParameters = lookup.mergeParameters(QuerySession.mergeParameters(
          session != null ? session.getParameters() : null, parameters));

      // See the EXPLAIN note in query(): a plan can be inspected before the values are known.
      if (!explain)
        checkParametersAreBound(parsed.parameters(), effectiveParameters);

      // An EXPLAIN of a statement that is run directly, not planned, describes it and runs nothing, as in Neo4j (issue #13927)
      if (explain && isRunWithoutPlan(statement))
        return explainCommandOnly(statement);

      // DDL statements (constraints) are executed directly without the planner pipeline
      if (statement instanceof CypherDDLStatement)
        return executeDDL((CypherDDLStatement) statement, effectiveParameters);

      // SHOW CONSTRAINTS / SHOW INDEXES are answered from the schema (issue #9706)
      if (statement instanceof CypherShowSchemaStatement show)
        return CypherSchemaCommands.execute(database, show, actualQuery, effectiveParameters);

      // SHOW PROCEDURES / SHOW FUNCTIONS are answered from the registries (issue #13541); an EXPLAIN of one lists nothing
      if (!explain && statement instanceof CypherShowRoutinesStatement show)
        return CypherRoutineCommands.execute(database, show, actualQuery, effectiveParameters);

      // Admin statements (user management) are executed directly against the security manager
      if (statement instanceof CypherAdminStatement)
        return executeAdmin((CypherAdminStatement) statement, actualQuery, effectiveParameters);

      // Transaction control statements (START TRANSACTION/COMMIT/ROLLBACK) are executed directly
      // against the database transaction API, bypassing the planner's auto-commit pipeline.
      if (statement instanceof CypherTransactionStatement)
        return executeTransaction((CypherTransactionStatement) statement);

      // Session management statements (SESSION SET/RESET/CLOSE) operate on the server session bound to
      // the current thread; executed directly, no planner pipeline.
      if (statement instanceof CypherSessionStatement)
        return executeSession((CypherSessionStatement) statement, session, effectiveParameters);

      return execute(planCacheKey(lookup), statement, configuration, effectiveParameters, explain, profile, timeExecution);
    } catch (final CommandExecutionException | CommandParsingException | SecurityException | NeedRetryException e) {
      // See query(): a retryable conflict must reach Database.transaction(..., retries) with its own type (#9487)
      throw e;
    } catch (final Exception e) {
      throw new CommandExecutionException("Error executing Cypher command: " + query, e);
    }
  }

  @Override
  public ResultSet command(final String query, final ContextConfiguration configuration, final Object... parameters) {
    return command(query, configuration, convertPositionalParameters(parameters));
  }

  /**
   * Whether the caller asked for the statement to be TIMED - not for it to be run differently.
   * <p>
   * {@code $profileExecution} is injected by the HTTP handler for Studio's {@code profileExecution: "detailed"},
   * and by {@code ServerDatabase} for every statement while the server profiler is recording. It turns on per-step
   * timing over the ordinary streaming execution, and is deliberately NOT folded into the {@code PROFILE} keyword's
   * own flag: doing that rerouted every Cypher statement on a recording server onto
   * {@link CypherExecutionPlan#profile()}, which drains the plan into heap, so the reported cost described a
   * materialising execution the statement never otherwise performs - the diagnostic changed what it was diagnosing
   * (issue #7330).
   * <p>
   * One method rather than a copy in {@link #query} and another in {@link #command}, so the two cannot drift apart
   * the way the folding they replace did.
   */
  private static boolean asksForTimedExecution(final Map<String, Object> parameters) {
    return parameters != null && Boolean.TRUE.equals(parameters.get("$profileExecution"));
  }

  /**
   * Fails the query when it references a parameter the caller never bound.
   * <p>
   * An unbound parameter used to evaluate to null, and null is a legal value everywhere, so the query ran
   * to completion against a value nobody supplied: a filter matched nothing, a predicate came out false
   * and each caller absorbed that into its neutral answer. That silence is what made issue #5501 and its
   * siblings invisible - a de-duplicating {@code WHERE NOT EXISTS { ... $id ... } CREATE ...} guard degraded
   * into an unconditional CREATE rather than failing. Neo4j raises here, and so do we now.
   * <p>
   * Bound to null is not unbound: a caller that explicitly passes {@code null} means it, and the query runs.
   *
   * @param referenced the parameter names the query text mentions, collected at parse time
   *
   * @throws CommandParameterMissingException listing every missing name, in the order the query mentions them
   */
  private static void checkParametersAreBound(final Set<String> referenced, final Map<String, Object> parameters) {
    if (referenced.isEmpty())
      return;

    // The common case is that nothing is missing, so the list is allocated only once one is found.
    List<String> missing = null;
    for (final String name : referenced) {
      if (parameters == null || !parameters.containsKey(name)) {
        if (missing == null)
          missing = new ArrayList<>(referenced.size());
        missing.add(name);
      }
    }

    if (missing != null)
      throw new CommandParameterMissingException(missing.toArray(new String[0]));
  }

  /**
   * The context the conditions of a conditional query are evaluated against: the database, the parameters, the functions.
   * A condition reads parameters only (the parser refuses anything else) and is expected to have no side effect.
   */
  private BasicCommandContext conditionContext(final Map<String, Object> parameters) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setInputParameters(parameters);
    CypherExecutionPlan.installFunctionResolver(context, CYPHER_FUNCTION_FACTORY);
    return context;
  }

  /**
   * Evaluates the condition of a conditional query branch. Only {@code true} takes the branch: null and false both pass to
   * the next one, as a WHERE does. Anything that is not a boolean is a type error rather than a silent "not taken".
   */
  private static boolean isConditionTrue(final Expression condition, final BasicCommandContext context) {
    final Object value = EXPRESSION_EVALUATOR.evaluate(condition, new ResultInternal(), context);
    if (value == null || value instanceof Boolean)
      return Boolean.TRUE.equals(value);
    throw new CommandSemanticException("Type mismatch: the condition of a conditional query (WHEN ... THEN) must be a BOOLEAN, got "
        + CypherFunctionHelper.cypherTypeName(value));
  }

  /**
   * The key the plan of a looked-up statement is cached under, or null when it must not be cached: a text with more literals than
   * a shape records is keyed as written, so only an exact resend could hit its entry, while the plan holds the whole statement
   * (issue #12605). Such a text is kept out of the statement cache for the same reason (issue #12350).
   */
  private static String planCacheKey(final Lookup<ParsedQuery> lookup) {
    return lookup.statement().bulk() ? null : lookup.cacheKey();
  }

  /**
   * Executes a parsed Cypher statement.
   *
   * @param queryString   the plan cache key (see {@link #planCacheKey}), null to plan without the cache
   * @param statement     the parsed Cypher statement
   * @param configuration context configuration
   * @param parameters    query parameters
   * @param explain       if true, return EXPLAIN output instead of executing
   * @param profile       if true, take the eager PROFILE path: drain the whole plan and return the metrics with it
   * @param timeExecution if true, time each step of the ordinary streaming execution and attach the resulting plan.
   *                      Unlike {@code profile} this changes nothing about what runs - see
   *                      {@link CypherExecutionPlan#execute(com.arcadedb.query.sql.executor.CommandContext, boolean)}
   *                      (issue #7330)
   * @return result set
   */
  private ResultSet execute(final String queryString, final CypherStatement statement, final ContextConfiguration configuration,
      final Map<String, Object> parameters, final boolean explain, final boolean profile, final boolean timeExecution) {
    // The resultSetLimit of the user's groups caps the rows the statement answers as a whole, a UNION included, and never the
    // records it reads (issue #12888). Not a statement run as a part of one already capped: a subquery reads every row it matches.
    // An EXPLAIN answers the plan and no row of data. The quota is read here once: the statement itself never asks for it
    if (!explain) {
      final long profiledLimit = database.getResultSetLimit();
      if (profiledLimit > -1 && !ProfiledLimitResultSet.isRunning())
        return ProfiledLimitResultSet.run(profiledLimit,
            () -> executeStatement(queryString, statement, configuration, parameters, false, profile, timeExecution));
    }
    return executeStatement(queryString, statement, configuration, parameters, explain, profile, timeExecution);
  }

  /**
   * {@link #execute} past the row cap of the user's quota: the statement as it runs, with every row it answers. The branch a
   * conditional query picks runs through here too, under the cap its statement already carries.
   */
  private ResultSet executeStatement(final String queryString, final CypherStatement statement,
      final ContextConfiguration configuration, final Map<String, Object> parameters, final boolean explain, final boolean profile,
      final boolean timeExecution) {
    // A conditional query runs one of its branches, picked now that the parameters its conditions read are known. Each branch
    // is planned and cached under a key of its own, since the same text runs different branches for different parameters.
    // The key carries a NUL inside it ("\0WHEN#i\0<query>"), and the lexer refuses a NUL outside a string literal, so no
    // query text that plans can equal a key.
    if (statement instanceof ConditionalStatement conditional) {
      final List<CypherStatement> branches = conditional.getBranches();
      // The conditions share one context: they read the same parameters
      final BasicCommandContext conditionContext = conditionContext(parameters);
      for (int i = 0; i < branches.size(); i++)
        if (isConditionTrue(conditional.getConditions().get(i), conditionContext))
          return executeStatement(queryString == null ? null : WHEN_BRANCH_KEY_PREFIX + i + "\u0000" + queryString, branches.get(i),
              configuration, parameters, explain, profile, timeExecution);
      if (conditional.getElseBranch() != null)
        return executeStatement(queryString == null ? null : ELSE_BRANCH_KEY_PREFIX + queryString, conditional.getElseBranch(),
            configuration, parameters, explain, profile, timeExecution);
      return new InternalResultSet();
    }

    final DatabaseInternal execDb = executionDatabase(statement);

    // A read-only statement writes nothing, so there is no half-written record for the scope to hold and no reason
    // to pay for one. A write statement is drained to completion inside plan.profile()/plan.execute(), so the line
    // after the call is the end of the statement and the moment Neo4j - and now we - enforce existence constraints
    // (issue #7945). A nested plan (CALL subquery, FOREACH body, UNION branch) joins this scope rather than opening
    // one of its own, so the whole statement is covered by this single pair.
    if (statement.isReadOnly() && !explain)
      // A plan that reads an index a concurrent DDL drops or rebuilds before the first row is planned again (issue #14060, and
      // #9331, #9615 for SQL): the request was fine and the same statement succeeds once the schema has settled. The planning is
      // inside the retry too, since the planner reads the indexes it picks more than once. The first attempt may take a cached plan
      // that predates the DDL, so the next attempts plan afresh, past the cache
      return new StaleIndexRetryResultSet(attempt -> {
        final CypherExecutionPlan plan = planStatement(attempt == 1 ? queryString : null, statement, configuration, parameters, execDb,
            false, profile);
        return profile ? plan.profile() : plan.execute(null, timeExecution);
      });

    final CypherExecutionPlan plan = planStatement(queryString, statement, configuration, parameters, execDb, explain, profile);
    if (explain)
      return plan.explain();

    if (execDb.isTransactionActive()) {
      return executeWrite(plan, execDb, profile, timeExecution);
    }

    // An AUTO-COMMIT write (issue #10190): the statement is one transaction, begun here and committed once it has run to
    // the end, as the HTTP handler does around every command and Neo4j does for an implicit transaction. The write steps
    // used to begin and commit their own, row by row, so a statement that failed kept what it wrote before the error, a
    // MERGE over several pairs conflicted with its own earlier rows, and a label round trip that moves the record met
    // it again in the scan of the label it put back, forever. A conflict re-runs the whole statement from committed
    // state, which is safe because nothing of the failed attempt survives in the database - unless a CALL { ... } IN
    // TRANSACTIONS already committed batches of it, which a second run would apply twice: that statement gets one attempt.
    // What a procedure did OUTSIDE the database (a call to another system) is repeated by the retry, as it is by the retry
    // of the HTTP handler and of Database.transaction(): such a procedure has to be idempotent, or run with retries at 1.
    // The statement is also one unit for memory: a write over millions of records is held until its commit, as over HTTP
    // and in Neo4j, and CALL { ... } IN TRANSACTIONS is the way to commit it in batches.
    // The conflict may have made a Graph Analytical View the plan reads stale, or dropped an index: an attempt after the first takes its
    // plan as a new statement would, or it would write what it computed from before the transaction it met (issue #15961)
    final ResultSet[] result = new ResultSet[1];
    final CypherExecutionPlan[] firstPlan = { plan };
    // A statement that commits batches of its own (CALL { } IN TRANSACTIONS, apoc.periodic.iterate) runs once, in an implicit transaction
    final boolean inTransactions = statement.hasSubqueryInTransactions() || statement.hasBatchCommittingProcedure();
    try {
      execDb.transaction(() -> {
        // A retried statement: the rows of the failed attempt give their heap back before it runs again
        discard(result);
        // Opened here around this one statement, as its auto-commit: an implicit transaction, which a CALL { ... } IN TRANSACTIONS
        // commits before each of its batches so the batch sees what the statement wrote before it (issue #13172)
        if (inTransactions)
          execDb.getTransaction().setImplicit(true);
        final CypherExecutionPlan attemptPlan = firstPlan[0] != null ?
            firstPlan[0] :
            planStatement(queryString, statement, configuration, parameters, execDb, false, profile);
        firstPlan[0] = null;
        result[0] = executeWrite(attemptPlan, execDb, profile, timeExecution);
      }, false, inTransactions ? 1 : execDb.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES));
    } catch (final RuntimeException | Error e) {
      // A statement whose commit failed answers no one
      discard(result);
      throw e;
    }
    return result[0];
  }

  /**
   * Plans a statement, from the plan cache when {@code queryString} is its key and the statement may use the cache (a bulk text
   * has no key, and nothing is cached for EXPLAIN, PROFILE or a user a view is withheld from).
   */
  private CypherExecutionPlan planStatement(final String queryString, final CypherStatement statement,
      final ContextConfiguration configuration, final Map<String, Object> parameters, final DatabaseInternal execDb, final boolean explain,
      final boolean profile) {
    final CypherExecutionPlan plan;
    // Only use plan cache for normal execution (not explain/profile). Nor for a statement planned without the key indexes (issue
    // #15397): a cached plan may read one, a plan built now reads none
    final boolean cacheable = !explain && !profile && queryString != null && !WithoutKeyIndexes.isActive();
    // planningEpoch is read before planning begins so put() can detect a DDL (DROP INDEX/ALTER TYPE/create-index) that invalidated
    // the cache concurrently with this planning and skip caching a plan already built against stale schema/index state (issue
    // #6671). And before the views are asked for: registering one invalidates the cache too
    final CypherPlanCache planCache = database.getCypherPlanCache();
    final long planningEpoch = planCache.getInvalidationEpoch();
    // A transaction holding uncommitted changes gets no Graph Analytical View: a cached plan may carry one it would read past those
    // changes, and a plan built now carries none, whoever the user is. Its plans are cached apart, for such transactions only
    // (issue #15852)
    final boolean withoutViews = cacheable && GraphTraversalProviderRegistry.isAnyProviderWithheld(execDb);
    // Nor is the cache used for a user a view is withheld from because the user may not read all it holds: a cached plan may carry
    // it, and a plan built now does not
    if (cacheable && (withoutViews || !GraphTraversalProviderRegistry.isWithheldFromCurrentUser(execDb))) {
      final KnownLabels labels = KnownLabels.of(execDb, statement, parameters);
      final PhysicalPlan physicalPlan = planCache.get(queryString, withoutViews, labels);
      // A cached plan that reads a view no longer usable (gone stale, dropped), or that walks the records because a view was
      // not ready when it was planned and now is (issue #9587), is planned again, and the new plan replaces it in the cache. A
      // plan estimated over the vertex types a user may read is neither reused for nor cached from a user who may not read them all
      if (physicalPlan != null && !physicalPlan.readsAnUnavailableView() && !physicalPlan.passesOverAReadyView()
          && physicalPlan.isSharedWithCurrentUser(execDb)) {
        // As planning does: the plans are shared by every user of the database
        ReadPatternTypes.checkReadable(execDb, physicalPlan.getReadTypes());
        // Reuse cached physical plan (avoids expensive statistics collection and optimization)
        plan = new CypherExecutionPlan(
            execDb, statement, parameters, configuration, physicalPlan, EXPRESSION_EVALUATOR);
      } else {
        // Create new plan from scratch and cache it, unless the cache was invalidated since planningEpoch
        final CypherExecutionPlanner planner = new CypherExecutionPlanner(execDb, statement, parameters,
            EXPRESSION_EVALUATOR, queryString);
        try (final ViewsPassedOver passedOver = GraphTraversalProviderRegistry.recordViewsPassedOver()) {
          plan = planner.createExecutionPlan(configuration);

          // Cache the physical plan for future use, with the views it passed over so it is planned again once one is ready
          if (plan.getPhysicalPlan() != null && plan.getPhysicalPlan().isSharedWithCurrentUser(execDb)) {
            plan.getPhysicalPlan().setViewsPassedOver(passedOver.getViews());
            planCache.put(queryString, withoutViews, labels, plan.getPhysicalPlan(), planningEpoch);
          }
        }
      }
    } else {
      // explain/profile mode, a bulk text (no key), or a view withheld from the user: always create new plan without caching
      final CypherExecutionPlanner planner = new CypherExecutionPlanner(execDb, statement, parameters,
          EXPRESSION_EVALUATOR, queryString);
      plan = planner.createExecutionPlan(configuration);
    }
    return plan;
  }

  /** Closes the result set an attempt of a write statement left, if any, which gives back the heap of its rows. */
  private static void discard(final ResultSet[] result) {
    if (result[0] != null) {
      result[0].close();
      result[0] = null;
    }
  }

  /** Runs a write statement inside the transaction already open, with the existence constraints checked at its end. */
  private static ResultSet executeWrite(final CypherExecutionPlan plan, final DatabaseInternal execDb, final boolean profile,
      final boolean timeExecution) {
    final DeferredExistenceChecks deferredChecks = DeferredExistenceChecks.open(execDb);
    ResultSet result = null;
    try {
      result = profile ? plan.profile() : plan.execute(null, timeExecution);
      if (deferredChecks != null && !deferredChecks.isEmpty())
        deferredChecks.check();
      return result;
    } catch (final RuntimeException | Error e) {
      // The rows of a statement that fails its checks are answered to no one: their heap goes back now
      if (result != null)
        result.close();
      // A statement that fails for any other reason leaves nothing provisional behind either: the records it
      // created and never completed are taken back without a second exception hiding this one. This also catches
      // the ValidationException check() itself raises, which lands here having already emptied the pending set -
      // so the discard below is a no-op then, not a second deletion of the records check() just removed.
      if (deferredChecks != null)
        deferredChecks.discard();
      // A write is not planned again on a stale index as a read is, it may already have written: it is refused with the retryable
      // conflict, and the retry of the auto-commit transaction runs the whole statement again (issues #11835, #14062). A step may
      // have wrapped it (a CommandExecutionException naming the clause), which must not turn it back into a plain failure
      final StaleIndexException stale = e instanceof RuntimeException && !(e instanceof NeedRetryException) ?
          CauseChain.find(e, StaleIndexException.class) : null;
      if (stale != null)
        throw stale.asWriteConflict();
      throw e;
    } finally {
      if (deferredChecks != null)
        deferredChecks.close();
    }
  }

  /**
   * The database a Cypher plan executes against, and therefore the one {@code CommandContext.getDatabase()} returns.
   * <p>
   * A write statement commits: the transaction {@link #execute} opens around it when the caller has none (#10190), and
   * the batches of a {@code CALL { ... } IN TRANSACTIONS}, which {@code SubqueryStep} begins and commits on
   * {@code context.getDatabase()}. Handing them the raw instance sends those commits to {@code LocalDatabase.commit()},
   * which on an HA leader applies the pages locally and never proposes them to Raft: followers then trail by exactly
   * those page versions and the next replicated entry touching one of them fails the version check (#5492, #5655). Off
   * HA the wrapper is the instance itself, so this is a no-op there. The write steps used to commit row by row on that
   * same database, which is how a bare {@code SET} once failed to replicate while a {@code CREATE}, committed through
   * {@code database.transaction(...)} and so through the wrapper, did not.
   * <p>
   * A read-only statement keeps the raw instance. It cannot commit, so resolving the wrapper would change nothing
   * about durability, while it would put the nested reads the steps issue on a different footing. Being precise
   * about which ones: {@code RaftReplicatedDatabase.lookupByRID}/{@code iterateType}/{@code lookupByKey} delegate
   * straight to the inner instance, so those are indifferent - but its {@code query(language, ...)} overloads open
   * with {@code waitForReadConsistency()}, and {@code ExistsExpression}, {@code CountExpression} and
   * {@code CollectExpression} all evaluate their subquery through exactly that call. Routing a read-only statement
   * through the wrapper would therefore add a read barrier to every {@code EXISTS}/{@code COUNT}/{@code COLLECT}
   * subquery, follower-local ones included. The switch is on {@code isReadOnly()} rather than on the entry point because
   * {@link #query} does not imply read-only here: {@code PROFILE} bypasses the idempotency gate and executes, so a
   * {@code PROFILE MATCH ... SET ...} reaches this method through {@code query()} and does write.
   *
   * One consequence worth knowing before you touch this: inside an explicit transaction the two instances are
   * deliberately mixed. {@code START TRANSACTION} opens on the wrapper, a read-only {@code MATCH} then runs against
   * the raw instance and a write in the same transaction against the wrapper. That is safe because the transaction
   * lives in the thread-local {@link DatabaseContext} keyed by database path, which both handles share, and because
   * a read never commits - so both see one transaction and only one of them can end it.
   *
   * @param statement the statement about to be planned, whose {@code isReadOnly()} already accounts for writes
   *                  nested in a {@code CALL} subquery
   */
  private DatabaseInternal executionDatabase(final CypherStatement statement) {
    return statement.isReadOnly() ? database : database.getWrappedDatabaseInstance();
  }

  /**
   * Executes a DDL statement (constraint creation/deletion) directly against the schema.
   */
  private ResultSet executeDDL(final CypherDDLStatement statement, final Map<String, Object> parameters) {
    // The schema permission is required for the whole statement, IF [NOT] EXISTS included
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    // CREATE INDEX $name ...: the name is the value of the parameter, as in Neo4j (the statement is shared, so it is copied)
    final CypherDDLStatement ddl = statement.resolveName(parameters);
    final Schema schema = database.getSchema();
    final QueryStatistics stats = new QueryStatistics();

    // A schema that names a label or a property twice is refused before anything is looked up or created, IF NOT EXISTS
    // included, as Neo4j's semantic check does (issue #13952)
    if (ddl.getKind() == CypherDDLStatement.Kind.CREATE_CONSTRAINT || ddl.getKind() == CypherDDLStatement.Kind.CREATE_INDEX)
      CypherSchemaRuleConflicts.requireNoRepeatedComponent(ddl);

    // What the statement changes in the schema no rollback takes back, so the retry of the block that ran it must not replay it
    // (issue #15233, as #14550 for the SQL schema statements). Reported also when the statement failed half way. A statement that
    // finds the schema as it wants it (CREATE ... IF NOT EXISTS of what is there) saves nothing and reports nothing
    final long schemaChanges = DDLExecutionPlan.schemaChangesOf(database);
    try {
      switch (ddl.getKind()) {
      case CREATE_CONSTRAINT:
        // One constraint statement at a time per database: a name is checked, then the schema is changed, then the name is
        // recorded, and two statements interleaving those steps could both take one name or both find no equivalent (#9706)
        synchronized (CypherConstraintRegistry.lockFor(database)) {
          executeCreateConstraint(ddl, schema, stats);
        }
        break;
      case DROP_CONSTRAINT:
        synchronized (CypherConstraintRegistry.lockFor(database)) {
          executeDropConstraint(ddl, schema, stats);
        }
        break;
      case CREATE_INDEX:
        // Under the constraint lock too: an index name is checked against the constraint names before it is taken (#9705)
        synchronized (CypherConstraintRegistry.lockFor(database)) {
          executeCreateIndex(ddl, schema, stats, parameters);
        }
        break;
      case DROP_INDEX:
        synchronized (CypherConstraintRegistry.lockFor(database)) {
          executeDropIndex(ddl, schema, stats);
        }
        break;
      }
    } finally {
      DDLExecutionPlan.reportSchemaChangeSince(database, schemaChanges);
    }

    final InternalResultSet result = new InternalResultSet();
    result.setStatistics(stats);
    return result;
  }

  /**
   * Whether a type index of the family {@code kind} builds already covers exactly {@code propertyNames}, looking both at the type's
   * own indexes and any inherited from a parent type. Used by Cypher index DDL to tell whether an {@code IF NOT EXISTS} create is a
   * genuine no-op, so the DDL result statistics (indexes added) only count schema changes that actually happened. A FULL_TEXT index (a TEXT or a
   * FULLTEXT one, told apart by the analyzer) and a key index sit side by side on the same properties (issue #13472), so one of
   * them does not make a request for the other a no-op.
   */
  private static boolean indexOfKindExistsOnProperties(final Schema schema, final String typeName, final String[] propertyNames,
      final CypherDDLStatement.IndexKind kind) {
    if (!schema.existsType(typeName))
      return false;
    final List<String> properties = Arrays.asList(propertyNames);
    for (final TypeIndex index : schema.getType(typeName).getAllIndexes(true)) {
      if (index.getType() == Schema.INDEX_TYPE.COLUMNAR || !index.getPropertyNames().equals(properties))
        continue;
      final boolean fullText = index.getType() == Schema.INDEX_TYPE.FULL_TEXT;
      final boolean matches = switch (kind) {
        case TEXT -> TextTrigramAnalyzer.isTextIndex(index);
        case FULLTEXT -> fullText && !TextTrigramAnalyzer.isTextIndex(index);
        // a point index is an LSM_TREE, told apart from a range one by the kind recorded on the type it is on, which is a
        // parent type for an inherited one (issue #14107)
        case POINT -> !fullText && CypherIndexKinds.isOfKind(schema.getType(index.getTypeName()), index.getName(), kind);
        case RANGE, VECTOR -> !fullText;
      };
      if (matches)
        return true;
    }
    return false;
  }

  /**
   * Like {@link #indexOfKindExistsOnProperties} but only reports a pre-existing UNIQUE index, of any family. A non-unique
   * index over the same properties does not satisfy a UNIQUE/KEY constraint, so adding the constraint
   * is a genuine schema change that must be counted.
   */
  private static boolean uniqueIndexExistsOnProperties(final Schema schema, final String typeName, final String[] propertyNames) {
    if (!schema.existsType(typeName))
      return false;
    final DocumentType type = schema.getType(typeName);
    final Index own = type.getIndexByProperties(propertyNames);
    if (own != null && own.isUnique())
      return true;
    final Index poly = type.getPolymorphicIndexByProperties(propertyNames);
    return poly != null && poly.isUnique();
  }

  /**
   * Creates the type a DDL statement names when it does not exist yet, since Cypher does not require types to be
   * pre-declared.
   * <p>
   * This is the one place a DDL statement reaches the schema with a label, and it does so without going through
   * {@link Labels#ensureCompositeType}, so it carries that method's separator guard itself: a label containing
   * {@link Labels#LABEL_SEPARATOR} would otherwise occupy the very name that the ordinary label set spelling out
   * its parts computes (issue #8100). The guard deliberately sits behind the existence check - a name containing
   * the separator is exactly what an existing composite type is called, so indexing or constraining one has to
   * keep working. The relationship branch carries the matching guard for edge type names, which landed on main
   * as issue #8118 while this branch was open: vertex and edge types share one namespace, so an edge type named
   * {@code A~B} permanently blocks the composite vertex type that the label set {@code [A, B]} computes.
   */
  private static void autoCreateDDLType(final Schema schema, final CypherDDLStatement ddl, final String typeName) {
    // The blank check runs before the existence check, unlike the separator one: a whitespace-only type name is
    // refused by no layer below this (TypeBuilder.create() tests isEmpty, not isBlank), so such a type can already
    // exist in a database written by SQL or the Java API, and indexing a label no other openCypher path accepts
    // would be the one way left to name it.
    Labels.requireNonBlankLabelName(typeName, "a label in this statement");

    if (schema.existsType(typeName))
      return;

    if (ddl.isForRelationship()) {
      Labels.requireUsableRelationshipTypeName(typeName);
      schema.getOrCreateEdgeType(typeName);
    } else
      schema.getOrCreateVertexType(Labels.requireUsableLabelName(typeName, "a label in this statement"));
  }

  /**
   * Changes the declared type of a property, keeping every other attribute of its declaration and refusing the change when a
   * stored record violates the new declaration (#9304). The schema has no in-place type change, so the property is recreated
   * from its own JSON; a refusal (or any failure, an Error included) puts the previous declaration back before rethrowing. The
   * check scans the whole type, as CREATE PROPERTY does.
   * <p>
   * The attributes no type restricts (MANDATORY, NOTNULL, READONLY, HIDDEN, EXTERNAL, COMPRESSION, custom values) are carried
   * over as they are. The ones expressed in the old type's terms - OF, REGEXP, MIN, MAX and DEFAULT - are carried over
   * only when the new type reads them the same way, and otherwise the statement is refused naming them (#9645): copied blindly
   * they left a property no value could be written through, and the scan of the stored records cannot notice it on a type that
   * holds none.
   */
  private void retypeProperty(final Schema schema, final String typeName, final Property existing, final DeclaredType target) {
    final DocumentType type = schema.getType(typeName);
    final String propName = existing.getName();
    final Database database = schema.getEmbedded().getDatabase();
    final Type newType = target.type();

    final List<String> notCarried = typeDependentAttributesNotCarried(database, existing, newType, target.replacesOfType());
    if (!notCarried.isEmpty())
      throw refuseRetype(typeName, existing, newType, notCarried, null);

    final JSONObject previous = existing.toJSON();
    final JSONObject retyped = new JSONObject(previous.toMap());
    // the name the declaration JSON resolves, which for an ARRAY_OF_* is not the constant's name (#10862)
    retyped.put("type", newType.getName());
    // a LIST<T> names its element type, so the declaration takes it rather than carrying the old one over (#9709)
    if (target.replacesOfType()) {
      if (target.ofType() != null)
        retyped.put("of", target.ofType());
      else
        retyped.remove("of");
    }

    if (existing instanceof final LocalProperty local)
      local.requireValuesCanBeSetAgain();
    type.dropProperty(propName);
    try {
      // since #12040 the schema itself refuses a literal DEFAULT the new type cannot hold: that refusal is reported as the
      // DEFAULT not carried over, as requireDefaultReadableAs reports a default that evaluates to no value of the new type
      final Property created = type.createProperty(propName, retyped, (attribute, e) -> {
        if ("default".equals(attribute))
          throw refuseRetype(typeName, existing, newType, List.of(defaultNotCarried(existing.getDefaultValueDefinition(), newType)), e);
        throw e;
      }, (p, value) -> setDefaultValueOf(existing, p, value));
      requireDefaultReadableAs(database, typeName, existing, created, newType);
      ExistingRecordsCheck.requireDeclaration(database, type, created);
    } catch (final Throwable e) {
      // the schema is not transactional: until the declaration is back, a concurrent write is not validated against it
      try {
        putDeclarationBack(type, existing, previous);
      } catch (final Throwable restoreFailure) {
        e.addSuppressed(restoreFailure);
      }
      throw e;
    }
  }

  /**
   * Puts back the declaration a retype replaced. Every attribute that can be put back is. One the schema refuses now - a DEFAULT an
   * earlier release accepted and the schema refuses at DDL time since #12040 (#6134 before it) - is left off: stopping at it would
   * also drop every attribute applied after it (MANDATORY, READONLY, NOTNULL, the bounds, the pattern, the custom values), and the
   * default was failing every record create of the type already.
   *
   * @param existing the property as it was before the retype
   * @param previous its declaration, read before the retype
   */
  private static void putDeclarationBack(final DocumentType type, final Property existing, final JSONObject previous) {
    final String propName = existing.getName();
    if (type.existsProperty(propName))
      type.dropProperty(propName);
    type.createProperty(propName, previous, (attribute, refusal) -> LogManager.instance().log(OpenCypherQueryEngine.class, Level.WARNING,
        "The %s of property '%s.%s' was not put back after the refused change of its type, because the schema refuses it: %s",
        attribute, type.getName(), propName, refusal.getMessage()), (p, value) -> setDefaultValueOf(existing, p, value));
  }

  /** The default of the previous declaration keeps its creator: who changes the type of the property did not write it. */
  private static void setDefaultValueOf(final Property existing, final Property created, final Object value) {
    if (created instanceof final LocalProperty local)
      local.setDefaultValueOf(existing, value);
    else
      created.setDefaultValue(value);
  }

  /**
   * The OF, REGEXP, MIN and MAX of {@code existing} that {@code newType} cannot hold with the meaning they have now, each
   * described with the reason. An empty list means every one of them, if set, carries over unchanged.
   */
  private static List<String> typeDependentAttributesNotCarried(final Database database, final Property existing,
      final Type newType, final boolean replacesOfType) {
    final Type oldType = existing.getType();
    final List<String> notCarried = new ArrayList<>(4);

    // the element type of a LIST is the value type of a MAP and nothing else: no other type has elements to constrain
    if (!replacesOfType && existing.getOfType() != null && !(hasElementType(oldType) && hasElementType(newType)))
      notCarried.add("OF '" + existing.getOfType() + "' (" + newType + " has no element type)");

    // a pattern is matched against the text form of the value, so it carries over when some value of the new type can be
    // written as a text it matches: '[0-9]+' moves between a LONG and a STRING, '[A-Z]+' refuses every value of a LONG. The
    // same check the declaration itself is held to, so a declaration the schema accepted is always one DROP CONSTRAINT can
    // put back (#9991)
    final String regexpReason = DocumentValidator.unusableRegexp(database, newType, existing.getRegexp());
    if (regexpReason != null)
      notCarried.add("REGEXP '" + existing.getRegexp() + "' (on " + newType + " it " + regexpReason + ")");

    final String minReason = boundNotCarried(database, oldType, newType, existing.getMin());
    if (minReason != null)
      notCarried.add("MIN '" + existing.getMin() + "' (" + minReason + ")");
    final String maxReason = boundNotCarried(database, oldType, newType, existing.getMax());
    if (maxReason != null)
      notCarried.add("MAX '" + existing.getMax() + "' (" + maxReason + ")");

    return notCarried;
  }

  private static boolean hasElementType(final Type type) {
    return type == Type.LIST || type == Type.MAP;
  }

  /**
   * Why a MIN or MAX of a property of {@code oldType} cannot serve the same purpose on {@code newType}, or null when it can:
   * the bound is a length on a STRING, a size on a collection and a value on a number or a date, so it carries over only
   * between two types that measure the same thing and when the new type can read it.
   */
  private static String boundNotCarried(final Database database, final Type oldType, final Type newType, final String bound) {
    if (bound == null)
      return null;
    final String oldMeasure = DocumentValidator.boundMeasure(oldType);
    final String newMeasure = DocumentValidator.boundMeasure(newType);
    if (newMeasure == null)
      return newType + " has no order and no size";
    if (oldMeasure == null)
      return oldType + " has no order and no size, so the bound has no meaning to carry";
    if (!newMeasure.equals(oldMeasure))
      return "a " + oldMeasure + " on " + oldType + ", a " + newMeasure + " on " + newType;
    return DocumentValidator.unreadableBound(database, newType, bound);
  }

  /**
   * The default of the previous declaration, or null when it produces none. A default that already failed to evaluate under
   * the old type counts as producing none: the new type is then only asked not to throw, which it was asked already.
   */
  private static Object evaluateDefaultOrNull(final Property property) {
    try {
      return property.getDefaultValue();
    } catch (final RuntimeException e) {
      return null;
    }
  }

  /**
   * Refuses the retype when the DEFAULT of the previous declaration does not produce a value of {@code newType}: it would be
   * stored, and every record created without the property would then fail on it (#9645). A default that produced a value
   * before and produces none now lost it in the conversion, which is the same failure without the exception.
   * <p>
   * A numeric default carried onto another numeric type has to keep its value: {@code Type.convert} narrows silently, so a
   * DOUBLE {@code 3.7} would become a LONG {@code 3}, and the bounds are refused for the same reason.
   * <p>
   * The new default is evaluated once. The old one is evaluated too only when the new one produced nothing, or when both types
   * are numeric and the new value has to be compared with it, so a default with a side effect (a sequence's next value) is
   * consumed at most twice by this DDL statement, and usually once.
   */
  private static void requireDefaultReadableAs(final Database database, final String typeName, final Property existing,
      final Property created, final Type newType) {
    final Object definition = created.getDefaultValueDefinition();
    if (definition == null)
      return;

    final String notCarried = defaultNotCarried(definition, newType);
    Object value;
    try {
      value = created.getDefaultValue();
      // a default set through the API as a non-String is returned verbatim: whether the new type can take it is asked here
      if (value != null)
        value = Type.convert(database, value, newType.getDefaultJavaType());
    } catch (final RuntimeException e) {
      throw refuseRetype(typeName, existing, newType, List.of(notCarried), e);
    }
    if (value == null) {
      if (evaluateDefaultOrNull(existing) != null)
        throw refuseRetype(typeName, existing, newType, List.of(notCarried), null);
      return;
    }

    if (value instanceof Number converted && NUMERIC_MEASURE.equals(DocumentValidator.boundMeasure(existing.getType()))
        && evaluateDefaultOrNull(existing) instanceof Number original
        && new BigDecimal(original.toString()).compareTo(new BigDecimal(converted.toString())) != 0)
      throw refuseRetype(typeName, existing, newType,
          List.of("DEFAULT `" + definition + "` (" + original + " becomes " + converted + " as a " + newType + ")"), null);
  }

  private static String defaultNotCarried(final Object definition, final Type newType) {
    return "DEFAULT `" + definition + "` (it does not evaluate to a " + newType + ")";
  }

  private static final String NUMERIC_MEASURE = DocumentValidator.boundMeasure(Type.LONG);

  /**
   * The refusal of a retype the property's own declaration cannot follow: a well-formed statement refused for what the schema holds
   * now, so an {@link ObjectInUseException} (a client error, HTTP 409) and not a plain {@link CommandExecutionException}, which every
   * protocol answered as a server fault (issue #14109).
   */
  private static ObjectInUseException refuseRetype(final String typeName, final Property existing, final Type newType,
      final List<String> notCarried, final Throwable cause) {
    return new ObjectInUseException(
        "Cannot change the type of property '" + typeName + "." + existing.getName() + "' from "
            + existing.getType() + " to " + newType + ": " + String.join(", ", notCarried)
            + " cannot be carried over to the new type. Change or remove them with ALTER PROPERTY first", cause);
  }

  private void executeCreateConstraint(final CypherDDLStatement ddl, final Schema schema, final QueryStatistics stats) {
    final String typeName = ddl.getLabelName();
    final String[] propertyNames = ddl.getPropertyNames().toArray(new String[0]);

    // A constraint name is unique across the database (#9646). Checked before anything is created, so a refused statement
    // leaves no type, property or index behind; IF NOT EXISTS makes a taken name a no-op, as in Neo4j. The check and the
    // registration at the end are not atomic with the schema changes in between, like every multi-step DDL here: two
    // concurrent CREATE CONSTRAINT statements with one name on different types can both pass it.
    final String constraintName = ddl.getConstraintName();
    final DocumentType nameOwner = CypherConstraintRegistry.findOwner(schema, constraintName);
    if (nameOwner != null) {
      if (ddl.isIfNotExists())
        return;
      throw CypherSchemaRuleConflicts.constraintNameTaken(ddl, constraintName,
          isSameConstraint(nameOwner, constraintName, ddl));
    }
    // Indexes and constraints share one namespace, as in Neo4j: since CREATE INDEX <name> names the index (#9705), a
    // constraint taking the same name would make DROP CONSTRAINT <name> drop the index instead
    if (constraintName != null && schema.existsIndex(constraintName)) {
      if (ddl.isIfNotExists())
        return;
      throw new AlreadyExistsException(AlreadyExistsException.Kind.INDEX, "There already exists an index called '" + constraintName + "'");
    }

    // For TYPED constraints, resolve the target type first so properties are created with the correct type
    final boolean isTyped = ddl.getConstraintKind() == CypherDDLStatement.ConstraintKind.TYPED;
    final DeclaredType explicitPropertyType = isTyped ? mapCypherType(ddl.getTypedName()) : null;

    // A property has one declared type, so a type constraint that disagrees with one already in place is refused, as in
    // Neo4j, rather than silently replacing it (#9706). Checked before anything is created, like the name.
    if (isTyped && schema.existsType(typeName)) {
      final String conflicting = CypherConstraintRegistry.findConflictingTyped(schema.getType(typeName), ddl.getPropertyNames(),
          explicitPropertyType.type(), explicitPropertyType.ofType(), explicitPropertyType.dimension());
      if (conflicting != null)
        throw new SchemaException("Constraint '" + conflicting + "' already requires another type of " + typeName + "."
            + String.join(", " + typeName + ".", ddl.getPropertyNames()) + ": drop it before requiring IS :: " + ddl.getTypedName());
    }

    // Checked before anything is created, like the name and the declared type
    if (isTyped && schema.existsType(typeName))
      requireBoundsLeaveRoomForDimension(schema.getType(typeName), propertyNames, ddl.getTypedName(), explicitPropertyType);

    autoCreateDDLType(schema, ddl, typeName);

    switch (ddl.getConstraintKind()) {
    case TYPED -> createTypeConstraint(ddl, schema, typeName, propertyNames, explicitPropertyType, stats);
    case NOT_NULL -> createExistenceConstraint(ddl, schema, typeName, propertyNames, stats);
    case UNIQUE, KEY -> createUniquenessConstraint(ddl, schema, typeName, propertyNames, stats);
    default -> throw new IllegalStateException("Unhandled constraint kind: " + ddl.getConstraintKind());
    }
  }

  /**
   * {@code REQUIRE n.p IS :: type}: declares the properties with the type. The stored values are checked, the properties declared and the
   * constraint recorded in one schema session, see {@link #declareOverStoredRecords}: the record of the constraint is what tells the
   * transactions still open which Cypher type holds the values they wrote ({@link CypherTypeConstraintCheck}).
   */
  private void createTypeConstraint(final CypherDDLStatement ddl, final Schema schema, final String typeName,
      final String[] propertyNames, final DeclaredType target, final QueryStatistics stats) {
    // The properties this statement declared, and the declarations a type constraint replaced: both are undone when the
    // constraint is dropped (#9706)
    final List<String> declared = new ArrayList<>(propertyNames.length);
    final JSONObject previous = new JSONObject();
    // The properties whose MIN and MAX a vector type constraint set to its dimension, cleared when it is dropped (#10862)
    final List<String> ownedBounds = new ArrayList<>(0);
    final Runnable record = () -> recordConstraint(ddl, schema, schema.getType(typeName),
        new CypherConstraintRegistry.Ownership(null, null, List.of(), declared, previous, target.type(), target.ofType(),
            target.dimension(), ownedBounds, ddl.getTypedName().toString()),
        !declared.isEmpty() || !previous.isEmpty() || !ownedBounds.isEmpty());

    // Declared already as it asks: nothing to check nor to declare, as in an IF NOT EXISTS re-run, which excludes no other transaction
    if (!changesDeclaration(schema.getType(typeName), propertyNames, target)) {
      record.run();
      return;
    }

    final Deque<Runnable> undo = new ArrayDeque<>();
    declareOverStoredRecords(schema, typeName, () -> {
      final DocumentType type = schema.getType(typeName);
      requireBoundsLeaveRoomForDimension(type, propertyNames, ddl.getTypedName(), target);
      // A stored value the type constraint does not hold refuses it, as in Neo4j, before the schema changes (#15506)
      requireStoredValuesConform(type, propertyNames, ddl.getTypedName(), target);
    }, () -> {
      final DocumentType type = schema.getType(typeName);
      for (final String propName : propertyNames) {
        final Property existing = type.getPropertyIfExists(propName);
        if (existing == null) {
          type.createProperty(propName, target.type(), target.ofType());
          undo.push(() -> CypherConstraintRegistry.undeclareIfUnused(type, propName));
          declared.add(propName);
        } else if (!target.isSatisfiedBy(existing)) {
          final JSONObject before = existing.toJSON();
          retypeProperty(schema, typeName, existing, target);
          undo.push(() -> putDeclarationBack(type, existing, before));
          previous.put(propName, CypherConstraintRegistry.declaration(existing.getType(), existing.getOfType()));
        }
        if (target.isVector()) {
          // the dimension, enforced on every later write as the item count of the array
          final Property vector = type.getProperty(propName);
          if (vector.getMin() == null && vector.getMax() == null) {
            final String bound = String.valueOf(target.dimension());
            undo.push(() -> {
              vector.setMin(null);
              vector.setMax(null);
            });
            vector.setMin(bound);
            vector.setMax(bound);
            ownedBounds.add(propName);
          }
        }
      }
      record.run();
    }, undo);
    stats.incConstraintsAdded();
  }

  /** {@code REQUIRE n.p IS NOT NULL}: makes the properties MANDATORY, declaring them first when they are not. */
  private void createExistenceConstraint(final CypherDDLStatement ddl, final Schema schema, final String typeName,
      final String[] propertyNames, final QueryStatistics stats) {
    final List<String> declared = new ArrayList<>(propertyNames.length);
    final List<String> ownedMandatory = new ArrayList<>(propertyNames.length);
    final Runnable record = () -> recordConstraint(ddl, schema, schema.getType(typeName),
        new CypherConstraintRegistry.Ownership(null, null, ownedMandatory, declared, new JSONObject(), null, null,
            CypherTypeName.NO_DIMENSION, List.of(), null), !ownedMandatory.isEmpty());

    if (notMandatory(schema.getType(typeName), propertyNames).length == 0) {
      record.run();
      return;
    }

    final Type[] inferred = new Type[propertyNames.length];
    final Deque<Runnable> undo = new ArrayDeque<>();
    declareOverStoredRecords(schema, typeName, () -> {
      // An existence constraint over a node that lacks the property is refused, as Neo4j does (#9112): the node would stay
      // in the database unable to take any update, and out of any index on the property
      final DocumentType type = schema.getType(typeName);
      ExistingRecordsCheck.requireExistence(schema.getEmbedded().getDatabase(), type, notMandatory(type, propertyNames), true, false);
      for (int i = 0; i < propertyNames.length; i++)
        if (type.getPropertyIfExists(propertyNames[i]) == null)
          inferred[i] = inferPropertyTypeFromExistingData(typeName, propertyNames[i]);
    }, () -> {
      final DocumentType type = schema.getType(typeName);
      for (int i = 0; i < propertyNames.length; i++)
        declareMandatory(type, propertyNames[i], inferred[i], declared, ownedMandatory, undo);
      record.run();
    }, undo);
    if (!ownedMandatory.isEmpty())
      stats.incConstraintsAdded();
  }

  /**
   * {@code REQUIRE n.p IS UNIQUE} and {@code REQUIRE n.p IS NODE KEY}: a unique index, and for a KEY the properties MANDATORY too.
   * <p>
   * The index build cannot run inside the schema session of the existence check, because it waits for the asynchronous writers, which
   * wait for the session to end. So a KEY checks the stored records twice: before the build, for the refusal to cost no build, and in
   * the session that makes the properties MANDATORY, for the records committed meanwhile (issue #15560).
   */
  private void createUniquenessConstraint(final CypherDDLStatement ddl, final Schema schema, final String typeName,
      final String[] propertyNames, final QueryStatistics stats) {
    final boolean isKey = ddl.getConstraintKind() == CypherDDLStatement.ConstraintKind.KEY;
    final Database database = schema.getEmbedded().getDatabase();
    if (isKey)
      ExistingRecordsCheck.requireExistence(database, schema.getType(typeName), notMandatory(schema.getType(typeName), propertyNames),
          true, false);

    // Track properties whose type stays undeclared so the index can fall back to STRING keys
    // without coercing future writes (see issue #4222).
    final Type[] defaultKeyTypes = new Type[propertyNames.length];
    boolean anyUndeclared = false;
    for (int i = 0; i < propertyNames.length; i++)
      if (schema.getType(typeName).getPropertyIfExists(propertyNames[i]) == null) {
        // A uniqueness constraint says nothing about the kind of the values, like a range index (issue #11579): declaring the
        // kind the records hold converted every later write of another kind, so 2.5 on integers was stored as 2 and then
        // refused as a duplicate of the 2 already there. Its index keys an undeclared property as text, as CREATE INDEX does.
        // A NODE KEY needs a declared property to be mandatory, so it keeps the inference. It declares the property once its
        // index is built, with the type the index keys it as: a duplicate refuses the build, and a declaration made before it
        // could not be taken back from under an index put back over it (issue #16374)
        defaultKeyTypes[i] = isKey ? keyTypeOfExistingData(typeName, propertyNames[i]) : Type.STRING;
        anyUndeclared = true;
      }

    final boolean existedBefore = uniqueIndexExistsOnProperties(schema, typeName, propertyNames);
    final TypeIndexBuilder b = schema.buildTypeIndex(typeName, propertyNames);
    b.withType(Schema.INDEX_TYPE.LSM_TREE);
    b.withUnique(true);
    b.withIgnoreIfExists(ddl.isIfNotExists());
    // A constraint says what the data must satisfy, so a plain index already on the property is upgraded rather than
    // reported as being in the way (#5675): ArcadeDB has one index per property set, and a unique one indexes the same keys.
    // Neo4j refuses the constraint with IndexAlreadyExists instead (#14495). The index comes back when the constraint is
    // dropped (#16374).
    b.withReplaceIfIncompatible(true);
    if (anyUndeclared)
      b.withDefaultKeyTypesForUndeclaredProperties(defaultKeyTypes);
    final TypeIndex created = createConstraintIndex(b, ddl, schema, typeName);
    // The index the constraint's unique index took the place of, put back when the constraint is dropped (issue #16374)
    final PendingIndexRebuild replacedIndex = b.getReplacedIndex();
    // a unique index of another kind (HASH) was there before, and is replaced as well
    final boolean indexAdded = !existedBefore || replacedIndex != null;
    // What this statement created, recorded under the constraint's name so DROP CONSTRAINT can undo exactly that (#9646)
    final String ownedIndex = indexAdded ? created.getName() : null;
    final List<String> declared = new ArrayList<>(propertyNames.length);
    final List<String> ownedMandatory = new ArrayList<>(propertyNames.length);

    final Runnable record = () -> {
      final DocumentType type = schema.getType(typeName);
      recordConstraint(ddl, schema, type, new CypherConstraintRegistry.Ownership(ownedIndex,
          CypherConstraintRegistry.describeReplacedIndex(type, replacedIndex), ownedMandatory, declared, new JSONObject(), null, null,
          CypherTypeName.NO_DIMENSION, List.of(), null), indexAdded || !ownedMandatory.isEmpty());
    };
    try {
      if (!isKey || notMandatory(schema.getType(typeName), propertyNames).length == 0)
        record.run();
      else
        declareOverStoredRecords(schema, typeName, () -> {
          final DocumentType type = schema.getType(typeName);
          ExistingRecordsCheck.requireExistence(database, type, notMandatory(type, propertyNames), true, false);
          for (int i = 0; i < propertyNames.length; i++)
            if (defaultKeyTypes[i] != null && type.getPropertyIfExists(propertyNames[i]) == null
                && keyTypeOfExistingData(typeName, propertyNames[i]) != defaultKeyTypes[i])
              throw new ConcurrentModificationException("Cannot create the constraint on " + typeName + "." + propertyNames[i]
                  + ": values of another type were stored while its index was being built. Please retry");
        }, () -> {
          final DocumentType type = schema.getType(typeName);
          for (int i = 0; i < propertyNames.length; i++)
            declareMandatory(type, propertyNames[i], defaultKeyTypes[i], declared, ownedMandatory, null);
          record.run();
          // what was declared is taken back with the index, below: a property an index is on cannot go before it
        }, null);
    } catch (final RuntimeException e) {
      undoUniqueness(schema, typeName, ownedIndex, replacedIndex, ownedMandatory, declared, e);
      throw e;
    }
    CypherConstraintRegistry.forgetReplacedIndex(schema.getType(typeName), replacedIndex);
    if (indexAdded)
      stats.incConstraintsAdded();
  }

  /** The type a NODE KEY keys and declares an undeclared property with: the one its stored values settle, or STRING. */
  private Type keyTypeOfExistingData(final String typeName, final String propertyName) {
    final Type inferred = inferPropertyTypeFromExistingData(typeName, propertyName);
    return inferred != null ? inferred : Type.STRING;
  }

  /** The properties of {@code propertyNames} that are not MANDATORY yet: what an existence constraint has to check and declare. */
  private static String[] notMandatory(final DocumentType type, final String[] propertyNames) {
    return Arrays.stream(propertyNames).filter(name -> {
      final Property declared = type.getPropertyIfExists(name);
      return declared == null || !declared.isMandatory();
    }).toArray(String[]::new);
  }

  /**
   * Makes a property MANDATORY, which needs it declared: as {@code typeIfUndeclared}, or with a generic STRING when no value says
   * better. What it did is added to {@code declared} and {@code ownedMandatory}, and its undo to {@code undo} when there is one.
   */
  private static void declareMandatory(final DocumentType type, final String propertyName, final Type typeIfUndeclared,
      final List<String> declared, final List<String> ownedMandatory, final Deque<Runnable> undo) {
    Property property = type.getPropertyIfExists(propertyName);
    if (property == null) {
      property = type.createProperty(propertyName, typeIfUndeclared != null ? typeIfUndeclared : Type.STRING);
      declared.add(propertyName);
      if (undo != null)
        undo.push(() -> CypherConstraintRegistry.undeclareIfUnused(type, propertyName));
    }
    if (!property.isMandatory()) {
      property.setMandatory(true);
      ownedMandatory.add(propertyName);
      if (undo != null) {
        final Property mandatory = property;
        undo.push(() -> mandatory.setMandatory(false));
      }
    }
  }

  /**
   * Checks the stored records and declares what the constraint needs in one schema session, as ALTER PROPERTY does (issue #15560): a
   * record committed between the two was seen by neither. The records of the transactions still open are checked by their commits
   * (issue #14770). Other work on the database waits for the scan of the type. The samples of a TIMESERIES type are not records, and
   * their check stays outside the session: it waits for a compaction of the type, which can be waiting for the same lock.
   * <p>
   * A refusal of {@code check}, which changes nothing, ends the session with nothing to publish. A failure of {@code declaration} is
   * rethrown once the session has ended: on an HA leader the property names it added to the dictionary must reach the followers.
   *
   * @param undo what takes back each change {@code declaration} made, the last one first, filled by {@code declaration}. Null when the
   *             caller takes them back itself
   */
  private static void declareOverStoredRecords(final Schema schema, final String typeName, final Runnable check,
      final Runnable declaration, final Deque<Runnable> undo) {
    final LocalSchema local = schema.getEmbedded();
    final RuntimeException[] failure = new RuntimeException[1];
    final Runnable declareOrTakeBack = () -> {
      try {
        declaration.run();
      } catch (final RuntimeException e) {
        failure[0] = e;
        if (undo != null)
          takeBack(local, typeName, undo, e);
      }
    };

    if (schema.getType(typeName) instanceof LocalTimeSeriesType) {
      check.run();
      declareOrTakeBack.run();
    } else
      local.recordCheckedChange(() -> {
        check.run();
        declareOrTakeBack.run();
      });

    if (failure[0] != null)
      throw failure[0];
  }

  private static void takeBack(final LocalSchema schema, final String typeName, final Deque<Runnable> undo, final RuntimeException failure) {
    while (!undo.isEmpty())
      try {
        schema.recordTakeBack(undo.pop());
      } catch (final RuntimeException undoFailure) {
        failure.addSuppressed(undoFailure);
        LogManager.instance().log(OpenCypherQueryEngine.class, Level.SEVERE,
            "Cannot undo the refused constraint on type '%s'", undoFailure, typeName);
      }
  }

  /**
   * Records the constraint. An IF NOT EXISTS that found the constraint already in place is a no-op and claims no name, as in Neo4j. A
   * constraint without a name is recorded under the one it is listed with (#9706), unless it changed nothing - what it requires was
   * there already and is listed as it was - or a constraint requiring the same is recorded already.
   */
  private static void recordConstraint(final CypherDDLStatement ddl, final Schema schema, final DocumentType constrained,
      final CypherConstraintRegistry.Ownership owned, final boolean changed) {
    final CypherDDLStatement.ConstraintKind kind = ddl.getConstraintKind();
    String recordAs = ddl.getConstraintName();
    if (recordAs == null && changed) {
      final String equivalent = CypherConstraintRegistry.findEquivalent(constrained, kind, ddl.getPropertyNames(), owned.declaredType(),
          owned.declaredOfType(), owned.dimension());
      if (equivalent == null)
        recordAs = CypherConstraintRegistry.freeGeneratedName(schema, constrained.getName(), kind, ddl.getPropertyNames());
      else if (owned.ownedIndex() != null)
        CypherConstraintRegistry.ownIndex(constrained, equivalent, owned.ownedIndex(), owned.replacedIndex());
    }
    if (recordAs != null && (changed || !ddl.isIfNotExists()))
      CypherConstraintRegistry.register(constrained, recordAs, kind, ddl.getPropertyNames().toArray(new String[0]), owned);
  }

  /**
   * Takes back what a UNIQUE or NODE KEY constraint did before it was refused with its index built already: a property that cannot be
   * declared or made mandatory (a sub type declares it with another type, say), or an entry the schema does not take. The refused
   * statement leaves the type as it found it, with the index it had replaced (issue #16374).
   */
  private static void undoUniqueness(final Schema schema, final String typeName, final String ownedIndex,
      final PendingIndexRebuild replacedIndex, final List<String> ownedMandatory, final List<String> declared,
      final RuntimeException failure) {
    try {
      final DocumentType type = schema.getType(typeName);
      if (ownedIndex != null)
        schema.dropIndex(ownedIndex);
      for (final String propName : ownedMandatory)
        type.getProperty(propName).setMandatory(false);
      for (final String propName : declared)
        CypherConstraintRegistry.undeclareIfUnused(type, propName);
      if (replacedIndex != null)
        replacedIndex.create(schema, restore -> restore.withReplayOfOwnIndex(true));
    } catch (final RuntimeException undoFailure) {
      failure.addSuppressed(undoFailure);
      LogManager.instance().log(OpenCypherQueryEngine.class, Level.SEVERE,
          "Cannot undo the refused constraint on type '%s'", undoFailure, typeName);
    }
  }

  /**
   * Builds the unique index of a UNIQUE or KEY constraint. An equivalent index already there is refused as Neo4j refuses it
   * (issue #13664): under the name the request asked for (or would be given), an equivalent schema rule, under another one a
   * constraint that already exists.
   */
  private static TypeIndex createConstraintIndex(final TypeIndexBuilder builder, final CypherDDLStatement ddl, final Schema schema,
      final String typeName) {
    try {
      return builder.create();
    } catch (final EquivalentIndexException e) {
      // the builder refuses over an inherited index too: the constraint that owns it is recorded on the type that holds it
      final TypeIndex existing = uniqueIndexOverPolymorphic(schema.getType(typeName), ddl.getPropertyNames());
      final DocumentType holder = existing != null ? schema.getType(existing.getTypeName()) : schema.getType(typeName);
      final String owner = existing != null ? CypherConstraintRegistry.findIndexOwner(schema, existing.getName()) : null;
      final CypherDDLStatement.ConstraintKind existingKind = owner != null ? CypherConstraintRegistry.kindOf(holder, owner) : null;
      // a unique index no constraint recorded is listed under its generated name, as SHOW CONSTRAINTS lists it
      final String existingName = owner != null ?
          owner :
          CypherConstraintRegistry.generatedName(holder.getName(), CypherDDLStatement.ConstraintKind.UNIQUE, ddl.getPropertyNames());
      final String requestedName = ddl.getConstraintName() != null ?
          ddl.getConstraintName() :
          CypherConstraintRegistry.generatedName(typeName, ddl.getConstraintKind(), ddl.getPropertyNames());
      throw CypherSchemaRuleConflicts.equivalentConstraint(e, ddl, requestedName, existingName, existingKind);
    }
  }

  /** The unique index over exactly these properties, the type's own first and then one a super type holds, or null. */
  private static TypeIndex uniqueIndexOverPolymorphic(final DocumentType type, final List<String> properties) {
    final TypeIndex own = CypherConstraintRegistry.uniqueIndexOver(type, properties);
    if (own != null)
      return own;
    for (final TypeIndex index : type.getAllIndexes(true))
      if (index.isUnique() && index.getPropertyNames().equals(properties))
        return index;
    return null;
  }

  /**
   * Whether the constraint {@code name}, recorded on {@code owner}, requires what the statement asks for: the same type, kind,
   * properties and, for a type constraint, the same declared type (issue #13664).
   */
  private static boolean isSameConstraint(final DocumentType owner, final String name, final CypherDDLStatement ddl) {
    // a node rule and a relationship rule are two definitions, even over the same name, properties and kind
    if (!owner.getName().equals(ddl.getLabelName()) || owner instanceof EdgeType != ddl.isForRelationship())
      return false;
    Type declaredType = null;
    String declaredOfType = null;
    int dimension = CypherTypeName.NO_DIMENSION;
    if (ddl.getConstraintKind() == CypherDDLStatement.ConstraintKind.TYPED) {
      final DeclaredType declared;
      try {
        declared = mapCypherType(ddl.getTypedName());
      } catch (final RuntimeException e) {
        // a type no constraint can require is no definition any constraint has
        return false;
      }
      declaredType = declared.type();
      declaredOfType = declared.ofType();
      dimension = declared.dimension();
    }
    return CypherConstraintRegistry.requiresTheSame(owner, name, ddl.getConstraintKind(), ddl.getPropertyNames(), declaredType,
        declaredOfType, dimension);
  }

  /**
   * A vector's dimension is the MIN and MAX of its declaration (an item count): bounds already there that say something else cannot
   * hold it, and are not the statement's to replace (#10862). Refused for what the schema holds, as a retype the declaration cannot
   * follow is (#14109).
   */
  private static void requireBoundsLeaveRoomForDimension(final DocumentType type, final String[] propertyNames,
      final CypherTypeName cypherType, final DeclaredType target) {
    if (!target.isVector())
      return;
    for (final String propName : propertyNames) {
      final Property existing = type.getPropertyIfExists(propName);
      if (existing != null && (existing.getMin() != null || existing.getMax() != null) && !hasDimensionBounds(existing, target.dimension()))
        throw new ObjectInUseException("Cannot require " + type.getName() + "." + propName + " IS :: " + cypherType
            + ": the property already carries MIN " + existing.getMin() + " and MAX " + existing.getMax()
            + ", and a vector's dimension is enforced through them. Change or remove them with ALTER PROPERTY first");
    }
  }

  /**
   * Whether the type constraint changes a declaration: false when every property is declared as it asks (and, for a vector, already
   * bounded), as an IF NOT EXISTS re-run is.
   */
  private static boolean changesDeclaration(final DocumentType type, final String[] propertyNames, final DeclaredType target) {
    for (final String propertyName : propertyNames) {
      final Property existing = type.getPropertyIfExists(propertyName);
      if (existing == null || !target.isSatisfiedBy(existing) || target.isVector() && existing.getMin() == null && existing.getMax() == null)
        return true;
    }
    return false;
  }

  /** Whether the property's MIN and MAX are both the item count {@code dimension}, as a vector type constraint sets them. */
  private static boolean hasDimensionBounds(final Property property, final int dimension) {
    return isBound(property.getMin(), dimension) && isBound(property.getMax(), dimension);
  }

  private static boolean isBound(final String bound, final int dimension) {
    if (bound == null)
      return false;
    try {
      return Long.parseLong(bound.trim()) == dimension;
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  /**
   * Refuses a property type constraint that a stored record already violates, as Neo4j does, before the statement changes the
   * schema (issue #15506). The declaration check of the retype accepts any value the new type can convert ({@code 86400} for a
   * DURATION, {@code '12'} for an INTEGER), but nothing rewrites the stored value: the record would keep a value its own
   * constraint answers false for ({@code n.d IS :: DURATION}). So every stored value is read as Cypher will read it once the
   * constraint is in place and asked {@code IS :: type}, in one scan of the type. A FLOAT32 or a decimal is a FLOAT to Cypher, but the
   * DOUBLE the constraint declares would key it unlike a scan compares it, so it is refused as CREATE PROPERTY refuses it (#15826).
   */
  private void requireStoredValuesConform(final DocumentType type, final String[] propertyNames, final CypherTypeName cypherType,
      final DeclaredType target) {
    // the declaration each property will have on the constrained type: the one asked for, or the one already there that holds it
    final Type[] declaredAfter = new Type[propertyNames.length];
    // the declaration the records of the type resolve now, which the new one shadows or replaces
    final Property[] resolvedNow = new Property[propertyNames.length];
    final boolean[] redeclared = new boolean[propertyNames.length];
    for (int i = 0; i < propertyNames.length; i++) {
      final Property existing = type.getPropertyIfExists(propertyNames[i]);
      final boolean satisfied = existing != null && target.isSatisfiedBy(existing);
      declaredAfter[i] = satisfied ? existing.getType() : target.type();
      redeclared[i] = !satisfied;
      resolvedNow[i] = type.getPolymorphicPropertyIfExists(propertyNames[i]);
    }

    final Iterator<Record> records = database.iterateType(type.getName(), true);
    while (records.hasNext()) {
      if (!(records.next() instanceof Document document))
        continue;
      final DocumentType recordType = document.getType();
      for (int i = 0; i < propertyNames.length; i++) {
        final String propertyName = propertyNames[i];
        // a record of a sub type that declares the property itself keeps reading it through that declaration
        final Property own = recordType != null ? recordType.getPolymorphicPropertyIfExists(propertyName) : null;
        final boolean governed = own == null || own == resolvedNow[i];
        final Type declared = governed ? declaredAfter[i] : own.getType();
        final Object value = TemporalUtil.convertFromStorage(document, propertyName, declared);
        if (value == null)
          continue;
        if (IsTypedExpression.conforms(value, cypherType)) {
          if (governed && redeclared[i] && DocumentValidator.comparesUnlikeItsKey(declared, value))
            throw new ValidationException(ValidationException.Kind.TYPE,
                "Cannot require " + type.getName() + "." + propertyName + " IS :: " + cypherType + ": in record "
                    + document.getIdentity() + " " + DocumentValidator.describeUnlikeItsKey(document, propertyName, declared, value));
          continue;
        }

        // A stored record that violates the constraint is refused as CREATE PROPERTY and ALTER PROPERTY refuse one, with the kind
        // of the constraint it violates (#12436, #12809)
        throw new ValidationException(ValidationException.Kind.TYPE,
            "Cannot require " + type.getName() + "." + propertyName + " IS :: " + cypherType + ": record " + document.getIdentity()
                + " holds " + CypherTypeConstraintCheck.describe(value));
      }
    }
  }

  /**
   * The ArcadeDB declaration a property type constraint asks for: the property type and, for a list, its element type.
   *
   * @param replacesOfType true when the Cypher type names the element type (a {@code LIST<T>}, where {@code LIST<ANY>} names
   *                       none), so the declaration takes it instead of carrying the previous one over
   */
  private record DeclaredType(Type type, String ofType, boolean replacesOfType, int dimension) {
    DeclaredType(final Type type, final String ofType, final boolean replacesOfType) {
      this(type, ofType, replacesOfType, CypherTypeName.NO_DIMENSION);
    }

    boolean isVector() {
      return dimension != CypherTypeName.NO_DIMENSION;
    }

    /**
     * Whether a property already declared satisfies the constraint, so it is left as it is. Every DATETIME precision holds a
     * LOCAL DATETIME: a property declared at a coarser precision keeps it rather than being widened behind its owner's back.
     */
    boolean isSatisfiedBy(final Property existing) {
      final Type existingType = existing.getType();
      final boolean sameType = existingType == type || (type == Type.DATETIME_NANOS && isDatetime(existingType));
      return sameType && (!replacesOfType || Objects.equals(existing.getOfType(), ofType));
    }

    private static boolean isDatetime(final Type type) {
      return type == Type.DATETIME || type == Type.DATETIME_SECOND || type == Type.DATETIME_MICROS || type == Type.DATETIME_NANOS;
    }
  }

  /**
   * Maps the Cypher type of a property type constraint onto an ArcadeDB declaration. A {@code LIST<T>} (or {@code T LIST}) is
   * a LIST of the element type {@code T} maps to (#9709); {@code LIST<ANY>} is a LIST of anything. A {@code NOT NULL} on the
   * type itself is refused, as in Neo4j: existence is a constraint of its own ({@code IS NOT NULL}), and a type constraint
   * that silently dropped it would claim more than it enforces.
   */
  private static DeclaredType mapCypherType(final CypherTypeName cypherType) {
    if (cypherType.nonNull())
      throw new CommandParsingException("A property type constraint cannot require NOT NULL (`IS :: " + cypherType
          + "`): declare the type without it and add an existence constraint (`REQUIRE n.p IS NOT NULL`)");
    if (cypherType.isVector())
      return mapVectorType(cypherType);
    if (cypherType.isList()) {
      final String element = cypherType.elementName();
      if (element == null || "ANY".equals(element))
        return new DeclaredType(Type.LIST, null, true);
      return new DeclaredType(Type.LIST, mapScalarCypherType(element, cypherType).name(), true);
    }
    return new DeclaredType(mapScalarCypherType(cypherType.name(), cypherType), null, false);
  }

  /**
   * Maps a canonical Cypher type name ({@link CypherTypeName#canonical}) onto an ArcadeDB Type. The GQL numeric width types map
   * onto ArcadeDB's widths (INT8->BYTE, INT16->SHORT, INT32->INTEGER, INTEGER->LONG, FLOAT32->FLOAT, FLOAT->DOUBLE) so a
   * declared property persists and reloads at that width, which is what makes a declared column satisfy its own IS TYPED.
   * The temporal types map onto the native type that holds each without loss: a LOCAL DATETIME at nanoseconds, a ZONED
   * DATETIME with its zone, a ZONED TIME with its offset and a DURATION as a duration (#9709). They used to be DATETIME (which
   * dropped the zone and the sub-millisecond digits), STRING and LONG, which refused every duration. A POINT is the map
   * {@code point()} produces, as it is stored when no type is declared.
   */
  private static Type mapScalarCypherType(final String name, final CypherTypeName written) {
    return switch (name) {
      case "BOOLEAN" -> Type.BOOLEAN;
      case "STRING" -> Type.STRING;
      case "INT8" -> Type.BYTE;
      case "INT16" -> Type.SHORT;
      case "INT32" -> Type.INTEGER;
      case "INTEGER" -> Type.LONG;
      case "FLOAT32" -> Type.FLOAT;
      case "FLOAT" -> Type.DOUBLE;
      case "DATE" -> Type.DATE;
      case "LOCAL DATETIME" -> Type.DATETIME_NANOS;
      case "ZONED DATETIME" -> Type.ZONED_DATETIME;
      case "LOCAL TIME" -> Type.LOCAL_TIME;
      case "ZONED TIME" -> Type.OFFSET_TIME;
      case "DURATION" -> Type.DURATION;
      case "POINT", "MAP" -> Type.MAP;
      default -> throw new CommandParsingException("Unsupported Cypher type in a property type constraint: " + written);
    };
  }

  /**
   * Maps {@code VECTOR<T>(n)} onto the primitive array ArcadeDB holds a vector of {@code T} in (an {@code INT8} vector is the
   * byte array of a BINARY), whose dimension the property's MIN and MAX enforce, as an item count, on every write (#10862).
   * Both the coordinate type and the dimension are required: a constraint without the dimension would not be the one Neo4j
   * enforces, and one without the coordinate type has no declaration to map to.
   */
  private static DeclaredType mapVectorType(final CypherTypeName cypherType) {
    if (cypherType.elementName() == null || cypherType.dimension() == CypherTypeName.NO_DIMENSION)
      throw new CommandParsingException("A property type constraint on a vector names its coordinate type and its dimension, "
          + "as in `IS :: VECTOR<FLOAT32>(768)`: found `IS :: " + cypherType + "`");
    final Type arrayType = switch (cypherType.elementName()) {
      case "INT8" -> Type.BINARY;
      case "INT16" -> Type.ARRAY_OF_SHORTS;
      case "INT32" -> Type.ARRAY_OF_INTEGERS;
      case "INTEGER" -> Type.ARRAY_OF_LONGS;
      case "FLOAT32" -> Type.ARRAY_OF_FLOATS;
      case "FLOAT" -> Type.ARRAY_OF_DOUBLES;
      default -> throw new CommandParsingException("Unsupported vector coordinate type in a property type constraint: " + cypherType);
    };
    return new DeclaredType(arrayType, null, true, cypherType.dimension());
  }

  /**
   * Executes an admin statement (user management) directly against the security manager.
   */
  private ResultSet executeAdmin(final CypherAdminStatement admin, final String query,
      final Map<String, Object> parameters) {
    // SHOW/TERMINATE TRANSACTIONS act on the server's running statements, not on the security manager: every user may run
    // them, and sees and stops only their own statements unless they administer the server (issue #9689)
    if (admin.isTransactionsCommand())
      return new CypherTransactionsCommand(database, EXPRESSION_EVALUATOR, query, parameters).execute(admin);

    final SecurityManager security = database.getSecurity();
    if (security == null)
      throw new CommandExecutionException("User management commands require server mode");

    if (managesUsers(admin))
      checkUserManagement();

    final InternalResultSet resultSet = new InternalResultSet();

    switch (admin.getKind()) {
    case SHOW_USERS: {
      final List<List<Object>> rows = new ArrayList<>();
      for (final String userName : security.getUsers()) {
        final Map<String, Object> info = security.getUserInfo(userName);
        rows.add(Arrays.asList(userName, info != null ? info.get("databases") : Set.of()));
      }
      addShowRows(resultSet, USER_COLUMNS, rows, query, parameters);
      break;
    }
    case SHOW_CURRENT_USER: {
      final String currentUser = database.getCurrentUserName();
      final Map<String, Object> info = currentUser != null ? security.getUserInfo(currentUser) : null;
      addShowRows(resultSet, USER_COLUMNS,
          List.of(Arrays.asList(currentUser != null ? currentUser : "", info != null ? info.get("databases") : Set.of())),
          query, parameters);
      break;
    }
    case CREATE_USER: {
      if (admin.isIfNotExists() && security.existsUser(admin.getUserName()))
        break;
      security.createUser(admin.getUserName(), admin.getPassword());
      break;
    }
    case DROP_USER: {
      if (!admin.isIfExists() && !security.existsUser(admin.getUserName()))
        throw missingUser(admin.getUserName());
      try {
        security.dropUser(admin.getUserName());
      } catch (final IllegalArgumentException e) {
        // A user the security manager refuses to drop (the server administrator, issue #12813): the caller's mistake, and
        // the reason has to reach it. Left to the rewrap of command(), the message would be "Error executing Cypher command"
        throw new CommandExecutionException(e.getMessage(), e);
      }
      break;
    }
    case ALTER_USER: {
      if (!security.existsUser(admin.getUserName()))
        throw missingUser(admin.getUserName());
      security.setUserPassword(admin.getUserName(), admin.getPassword());
      break;
    }
    }

    return resultSet;
  }

  /** Whether the statement reads or changes the users of the server: everything but SHOW CURRENT USER and the TRANSACTIONS ones. */
  private static boolean managesUsers(final CypherAdminStatement admin) {
    return admin.getKind() != CypherAdminStatement.Kind.SHOW_CURRENT_USER && !admin.isTransactionsCommand();
  }

  /**
   * Users belong to the server and not to this database, so managing them takes the server administrator, as it does on the
   * {@code /api/v1/server/users} routes. An embedded caller, with no user bound, is not restricted.
   */
  private void checkUserManagement() {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);

    // Before the check on the user: stored code never runs as the server administrator, whoever calls it
    checkNotInUserCode();

    final SecurityDatabaseUser user = LocalSourceAccess.currentUser(database);
    if (user != null && !user.isServerAdministrator())
      throw new SecurityException("User '" + user.getName() + "' is not allowed to manage users: it takes the server administrator");

    // A callback of an asynchronous operation runs on a worker with no user bound, whoever submitted it
    if (user == null && Thread.currentThread() instanceof DatabaseAsyncExecutorImpl.AsyncThread)
      throw new SecurityException("Users cannot be managed from an asynchronous operation that has no user");
  }

  /** A function or a trigger runs as whoever calls or fires it, who did not ask for a change of the users. */
  private static void checkNotInUserCode() {
    if (UserCodeNesting.current() > 0)
      throw new SecurityException("Users cannot be managed from a function or a trigger");
  }

  /**
   * The refusal of DROP USER / ALTER USER naming a user the server does not have: the caller's mistake (Neo4j answers it
   * {@code InvalidArguments}), so the {@link IllegalArgumentException} under it decides the category on every protocol (issue
   * #11384), while the {@link CommandExecutionException} on top keeps the message through the rewrap of {@code command()}, which
   * passes that type through as it is, and keeps the type embedded callers catch.
   */
  private static CommandExecutionException missingUser(final String userName) {
    final String message = "User '" + userName + "' does not exist";
    return new CommandExecutionException(message, new IllegalArgumentException(message));
  }

  /**
   * Adds the rows of a {@code SHOW} command to its result set, with the command's own {@code YIELD}/{@code WHERE}
   * tail applied to them.
   * <p>
   * These commands are answered from the security manager rather than from a query plan, so the tail - which the
   * grammar accepts on every {@code SHOW} - had nothing applying it and was silently dropped, the same gap issue
   * #7946 reports for {@code SHOW DATABASES} on the Bolt wire. It is applied here by {@link ShowCommandTail}, so a
   * predicate means the same thing on either.
   */
  private void addShowRows(final InternalResultSet resultSet, final List<String> columns, final List<List<Object>> rows,
      final String query, final Map<String, Object> parameters) {
    final ShowCommandTail.Table table = ShowCommandTail.apply(database, query, columns, rows, parameters);

    for (final List<Object> row : table.rows()) {
      final ResultInternal result = new ResultInternal();
      for (int i = 0; i < table.fields().size(); i++)
        result.setProperty(table.fields().get(i), i < row.size() ? row.get(i) : null);
      resultSet.add(result);
    }
  }

  /**
   * Executes a transaction control statement (START TRANSACTION/COMMIT/ROLLBACK) directly against the
   * database transaction API. The opened transaction outlives this command so subsequent write commands
   * reuse it and only COMMIT/ROLLBACK finalize it, matching the SQL BEGIN/COMMIT/ROLLBACK semantics.
   * <p>
   * Note on nesting (same behavior as SQL BEGIN): a second START TRANSACTION while one is already active
   * does not error - it opens a <em>nested</em> transaction. A following COMMIT/ROLLBACK then finalizes
   * only that inner transaction, leaving the outer one active. Callers that did not intend to nest must
   * balance each START TRANSACTION with its own COMMIT/ROLLBACK.
   */
  private ResultSet executeTransaction(final CypherTransactionStatement txn) {
    // The transaction this statement drives has to be the replicated one - see executionDatabase(). COMMIT is the
    // only kind where the two instances differ (begin/rollback delegate to the inner database on the Raft wrapper
    // too), but all three resolve it so the statement never straddles both.
    final DatabaseInternal txDatabase = database.getWrappedDatabaseInstance();

    final InternalResultSet resultSet = new InternalResultSet();
    final ResultInternal result = new ResultInternal(txDatabase);

    switch (txn.getKind()) {
    case BEGIN:
      final String isolationLevel = txn.getIsolationLevel();
      if (isolationLevel != null) {
        final Database.TRANSACTION_ISOLATION_LEVEL level;
        try {
          // A level the engine cannot provide is refused, with the words every surface refuses it with (issue #10386)
          level = IsolationLevels.parse(isolationLevel.toUpperCase(Locale.ENGLISH));
        } catch (final IllegalArgumentException e) {
          throw new CommandParsingException(e.getMessage());
        }
        txDatabase.begin(level);
      } else
        txDatabase.begin();
      result.setProperty("operation", "begin");
      break;
    case COMMIT:
      if (!txDatabase.isTransactionActive())
        throw new CommandExecutionException("No active transaction to COMMIT (issue a START TRANSACTION first)");
      txDatabase.commit();
      result.setProperty("operation", "commit");
      break;
    case ROLLBACK:
      // rollback() is idempotent: with no active transaction it is a no-op, so ROLLBACK is lenient.
      txDatabase.rollback();
      result.setProperty("operation", "rollback");
      break;
    default:
      throw new IllegalStateException("Unhandled transaction kind: " + txn.getKind());
    }

    resultSet.add(result);
    return resultSet;
  }

  /**
   * Returns the {@link QuerySession} attached to this thread's context by the server (HTTP/Bolt), or
   * {@code null} in embedded use. Resolved once per command/query and threaded to both the parameter merge
   * and {@link #executeSession} so the thread-context is not looked up twice. Session parameters become
   * visible to a Cypher command or query as {@code $name} only on this OpenCypher engine path, since they
   * are a GQL concept.
   */
  private QuerySession currentQuerySession() {
    final DatabaseContext.DatabaseContextTL ctx = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return ctx != null ? ctx.getQuerySession() : null;
  }

  /**
   * Executes a session management statement (SESSION SET/RESET/CLOSE) against the {@link QuerySession}
   * attached to the current thread context by the server. In embedded use (no server session) there is
   * nothing attached, so the statement reports an actionable error rather than silently doing nothing.
   */
  private ResultSet executeSession(final CypherSessionStatement stmt, final QuerySession session,
      final Map<String, Object> parameters) {
    if (session == null)
      throw new CommandExecutionException(
          "SESSION statements require a server session (set the 'arcadedb-session-id' HTTP header); not available in embedded mode");

    final InternalResultSet resultSet = new InternalResultSet();
    final ResultInternal result = new ResultInternal(database);

    switch (stmt.getKind()) {
    case SET:
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      // 'parameters' already carries the session parameters (merged once in command()), so a value can
      // reference an earlier session parameter or a request parameter.
      context.setInputParameters(parameters);
      final Object value = EXPRESSION_EVALUATOR.evaluate(stmt.getValueExpression(), new ResultInternal(database), context);
      session.setParameter(stmt.getParameterName(), value);
      result.setProperty("operation", "set");
      result.setProperty("name", stmt.getParameterName());
      result.setProperty("value", value);
      break;
    case RESET:
      session.reset();
      result.setProperty("operation", "reset");
      break;
    case CLOSE:
      // Depending on the owner, close() may roll back the session's transaction (HTTP). It runs while this
      // command is still in flight, so any further DB operation issued in the same request/session after
      // SESSION CLOSE would act on an already-finalized transaction.
      session.close();
      result.setProperty("operation", "close");
      break;
    default:
      throw new IllegalStateException("Unhandled session kind: " + stmt.getKind());
    }

    resultSet.add(result);
    return resultSet;
  }

  /**
   * Drops a constraint by the name {@code SHOW CONSTRAINTS} lists it under, undoing what its {@code CREATE CONSTRAINT}
   * created (#9646, #9706): the name the statement gave it, or the one generated for it when it gave none. The name of a
   * unique index drops the constraint that created it, or the index alone when no recorded constraint did. A requirement
   * declared outside Cypher (a MANDATORY flag, a declared type) is listed and dropped under its generated name too. Any other
   * name raises unless {@code IF EXISTS} is given.
   */
  private void executeDropConstraint(final CypherDDLStatement ddl, final Schema schema, final QueryStatistics stats) {
    final String constraintName = ddl.getConstraintName();
    if (CypherConstraintRegistry.drop(schema, constraintName, this::retypeForConstraintDrop)) {
      stats.incConstraintsRemoved();
      return;
    }
    // A unique index only: a plain one is no constraint, and since CREATE INDEX <name> names the index (#9705) its name
    // would otherwise drop it through DROP CONSTRAINT
    if (schema.existsIndex(constraintName) && schema.getIndexByName(constraintName).isUnique()) {
      final String owner = CypherConstraintRegistry.findIndexOwner(schema, constraintName);
      if (owner != null)
        CypherConstraintRegistry.drop(schema, owner, this::retypeForConstraintDrop);
      else
        schema.dropIndex(constraintName);
      stats.incConstraintsRemoved();
      return;
    }
    if (CypherSchemaCommands.dropUnrecordedConstraint(schema, constraintName)) {
      stats.incConstraintsRemoved();
      return;
    }
    if (!ddl.isIfExists())
      // Neo4j's failure and words (issue #13686): a Bolt client tells a failed drop from a statement the schema cannot answer
      throw new ConstraintDropFailedException(
          "Unable to drop constraint `" + constraintName + "`: No such constraint " + constraintName + ".");
  }

  /** Puts back the declaration a type constraint replaced, through the same checks as the retype that replaced it. */
  private void retypeForConstraintDrop(final DocumentType type, final Property property, final Type newType, final String newOfType) {
    retypeProperty(type.getSchema(), type.getName(), property, new DeclaredType(newType, newOfType, true));
  }

  /**
   * Creates the index under the name the statement gives it, or {@code Type[properties]} when it gives none (#9705). Names
   * are unique across indexes and constraints, as in Neo4j: a taken name raises, and with {@code IF NOT EXISTS} it is a
   * no-op, like an equivalent index under another name.
   */
  private void executeCreateIndex(final CypherDDLStatement ddl, final Schema schema, final QueryStatistics stats,
      final Map<String, Object> parameters) {
    if (ddl.getLabelNames().size() > 1) {
      executeCreateMultiTypeIndex(ddl, schema, stats, parameters);
      return;
    }
    final String typeName = ddl.getLabelName();
    final String[] propertyNames = ddl.getPropertyNames().toArray(new String[0]);
    final String indexName = ddl.getConstraintName();

    // Checked before anything is created, so a refused statement leaves no type or property behind
    if (indexName != null) {
      final boolean taken = schema.existsIndex(indexName) || MultiTypeIndexes.find(schema, indexName) != null;
      if (taken || CypherConstraintRegistry.findOwner(schema, indexName) != null) {
        if (ddl.isIfNotExists())
          return;
        throw CypherSchemaRuleConflicts.indexNameTaken(schema, ddl, indexName, taken);
      }
    }

    // The OPTIONS of a vector or full-text index are read before anything is created too, for the same reason (#10678)
    final JSONObject indexMetadata = switch (ddl.getIndexKind()) {
      case VECTOR -> CypherIndexOptions.vectorMetadata(evaluateIndexOptions(ddl, parameters), typeName, propertyNames,
          () -> dimensionsOfExistingVectors(schema, typeName, propertyNames[0]), database.getConfiguration());
      case FULLTEXT -> CypherIndexOptions.fullTextMetadata(evaluateIndexOptions(ddl, parameters), typeName, propertyNames);
      case TEXT -> CypherIndexOptions.textMetadata();
      case RANGE, POINT -> null;
    };

    final BuiltIndex built = buildTypeIndex(ddl, schema, typeName, propertyNames, indexName, indexMetadata);
    if (!built.existedBefore())
      stats.incIndexesAdded();
  }

  /**
   * The index one type got from a {@code CREATE INDEX}, whether the type already had an equivalent one, and the properties the
   * statement declared on the type for it (what a later failure of the same statement has to take back).
   */
  private record BuiltIndex(TypeIndex index, boolean existedBefore, String typeName, List<String> declared) {
  }

  /**
   * {@code CREATE VECTOR INDEX} and {@code CREATE FULLTEXT INDEX} over several labels or relationship types (issue #10914):
   * one index per type, tied together by the name {@link MultiTypeIndexes} records. The name is taken like any index
   * name; with none, one is made from the labels and the properties. A statement that fails part-way drops the indexes it
   * built, so it leaves nothing behind but the types it named.
   */
  private void executeCreateMultiTypeIndex(final CypherDDLStatement ddl, final Schema schema, final QueryStatistics stats,
      final Map<String, Object> parameters) {
    final List<String> labels = ddl.getLabelNames();
    final String[] propertyNames = ddl.getPropertyNames().toArray(new String[0]);
    final CypherDDLStatement.IndexKind kind = ddl.getIndexKind();
    final String indexName = ddl.getConstraintName() != null ?
        ddl.getConstraintName() :
        String.join("_", labels) + "_" + String.join("_", propertyNames) + "_" + kind.name().toLowerCase(Locale.ROOT);

    final boolean taken = schema.existsIndex(indexName) || MultiTypeIndexes.find(schema, indexName) != null;
    if (taken || CypherConstraintRegistry.findOwner(schema, indexName) != null) {
      if (ddl.isIfNotExists())
        return;
      throw CypherSchemaRuleConflicts.indexNameTaken(schema, ddl, indexName, taken);
    }

    // The OPTIONS are read for every type before anything is created, as for one type
    final Object options = evaluateIndexOptions(ddl, parameters);
    final List<JSONObject> metadata = new ArrayList<>(labels.size());
    for (final String label : labels)
      metadata.add(switch (kind) {
        case VECTOR -> CypherIndexOptions.vectorMetadata(options, label, propertyNames,
            () -> dimensionsOfExistingVectors(schema, label, propertyNames[0]), database.getConfiguration());
        case FULLTEXT -> CypherIndexOptions.fullTextMetadata(options, label, propertyNames);
        case RANGE, TEXT, POINT -> throw new CommandParsingException("Only a vector or a full-text index can span several labels");
      });

    final List<String> indexNames = new ArrayList<>(labels.size());
    final List<String> owned = new ArrayList<>(labels.size());
    final List<BuiltIndex> builtSoFar = new ArrayList<>(labels.size());
    try {
      for (int i = 0; i < labels.size(); i++) {
        final BuiltIndex built = buildTypeIndex(ddl, schema, labels.get(i), propertyNames, null, metadata.get(i));
        builtSoFar.add(built);
        indexNames.add(built.index().getName());
        if (!built.existedBefore())
          owned.add(built.index().getName());
      }
      if (kind == CypherDDLStatement.IndexKind.VECTOR)
        requireSameVectorShape(schema, indexNames);
      final MultiTypeIndexes.Kind logicalKind =
          kind == CypherDDLStatement.IndexKind.VECTOR ? MultiTypeIndexes.Kind.VECTOR : MultiTypeIndexes.Kind.FULLTEXT;
      MultiTypeIndexes.register(schema, new MultiTypeIndexes.Entry(indexName, logicalKind, ddl.isForRelationship(), labels,
          ddl.getPropertyNames(), indexNames, owned));
    } catch (final RuntimeException e) {
      for (final String name : owned)
        try {
          schema.dropIndex(name);
        } catch (final RuntimeException dropFailure) {
          e.addSuppressed(dropFailure);
        }
      // the properties the statement declared for the indexes it just dropped go too, or the types keep a declaration nobody
      // asked for, which coerces every later write (issue #8999)
      for (final BuiltIndex built : builtSoFar) {
        // only the marker this statement wrote: an index an IF NOT EXISTS reused keeps its own (#13725)
        if (!built.declared().isEmpty())
          try {
            CypherConstraintRegistry.forgetIndexDeclaration(schema.getType(built.typeName()), built.index().getName());
          } catch (final RuntimeException dropFailure) {
            e.addSuppressed(dropFailure);
          }
        for (final String declared : built.declared())
          try {
            final DocumentType type = schema.getType(built.typeName());
            if (type.existsProperty(declared))
              type.dropProperty(declared);
          } catch (final RuntimeException dropFailure) {
            e.addSuppressed(dropFailure);
          }
      }
      throw e;
    }

    if (!owned.isEmpty())
      stats.incIndexesAdded();
  }

  /**
   * The vector indexes one logical index spans answer one query: their distances are comparable only when they measure the
   * same thing, so a statement whose types ended up with other dimensions or another similarity function is refused.
   */
  private static void requireSameVectorShape(final Schema schema, final List<String> indexNames) {
    int dimensions = -1;
    VectorSimilarityFunction similarity = null;
    for (final String name : indexNames) {
      final IndexInternal[] bucketIndexes = ((TypeIndex) schema.getIndexByName(name)).getIndexesOnBuckets();
      if (bucketIndexes.length == 0 || !(bucketIndexes[0] instanceof LSMVectorIndex vector))
        continue;
      if (similarity == null) {
        dimensions = vector.getDimensions();
        similarity = vector.getSimilarityFunction();
      } else if (dimensions != vector.getDimensions() || similarity != vector.getSimilarityFunction())
        throw new CommandParsingException("A vector index over several labels needs the same vector.dimensions and "
            + "vector.similarity_function on each of them: '" + name + "' has " + vector.getDimensions() + " and "
            + vector.getSimilarityFunction() + ", the first has " + dimensions + " and " + similarity);
    }
  }

  /** Builds the index of one type, creating the type and declaring the properties it needs. */
  private BuiltIndex buildTypeIndex(final CypherDDLStatement ddl, final Schema schema, final String typeName,
      final String[] propertyNames, final String indexName, final JSONObject indexMetadata) {
    autoCreateDDLType(schema, ddl, typeName);

    // Cypher properties are dynamically typed and travel over Bolt with their actual Java type
    // (e.g. {@code Long} for numeric literals). Hard-coding {@link Type#STRING} when the property
    // is missing from the schema used to coerce every future write to a {@link String}, which
    // breaks Cypher's strict-typed equality on follow-up MATCH (issue #4222). Declaring the type the existing records hold
    // instead converted every later write of another kind to it (2.5 stored as 2, the string '7' as the number 7, a date as
    // epoch milliseconds - issue #11579): a range index does not constrain the values of a property, as in Neo4j. So the
    // property stays undeclared, whether records hold it already or not, and the index builder falls back to STRING keys
    // for it (one key per number however it was written, #8993). Writes then preserve the original Java type and
    // downstream Cypher comparisons work correctly.
    // A vector index is the exception: it reads its property as an ARRAY_OF_FLOATS, so an undeclared one is declared so, as
    // SQL CREATE INDEX ... LSM_VECTOR asks the user to do first (#10678). A full-text index tokenizes the text of the value,
    // so its keys are always strings and its properties stay undeclared.
    final DocumentType type = schema.getType(typeName);
    final Type[] defaultKeyTypes = new Type[propertyNames.length];
    final List<String> declaredHere = new ArrayList<>();
    boolean anyUndeclared = false;
    for (int i = 0; i < propertyNames.length; i++) {
      final String propName = propertyNames[i];
      if (type.getPolymorphicPropertyIfExists(propName) != null)
        continue;
      if (ddl.getIndexKind() == CypherDDLStatement.IndexKind.VECTOR) {
        type.createProperty(propName, Type.ARRAY_OF_FLOATS);
        declaredHere.add(propName);
      } else {
        defaultKeyTypes[i] = Type.STRING;
        anyUndeclared = true;
      }
    }

    final boolean existedBefore = indexOfKindExistsOnProperties(schema, typeName, propertyNames, ddl.getIndexKind());
    // a marker left by an index dropped outside Cypher must not be revived by this one, even when it declares nothing (#13725),
    // and neither must the kind such an index was created with (#14107)
    CypherConstraintRegistry.clearStaleIndexDeclarations(type);
    CypherIndexKinds.clearStale(type);
    final TypeIndexBuilder generic = schema.buildTypeIndex(typeName, propertyNames);
    generic.withUnique(false);
    generic.withIgnoreIfExists(ddl.isIfNotExists());
    // An equivalent index under another name satisfies IF NOT EXISTS, as in Neo4j: the name is not asked for then, or the
    // builder would refuse the request over the name alone (#6921)
    if (indexName != null && !(existedBefore && ddl.isIfNotExists()))
      generic.withIndexName(indexName);
    if (anyUndeclared)
      generic.withDefaultKeyTypesForUndeclaredProperties(defaultKeyTypes);
    final TypeIndexBuilder builder;
    final TypeIndex created;
    try {
      builder = withIndexKind(generic, ddl.getIndexKind(), indexMetadata);
      created = builder.create();
    } catch (final RuntimeException e) {
      // The declarations above are part of this statement: a build that fails must not leave the type with properties
      // nobody asked for, which coerce every later write (issue #8999)
      for (final String declared : declaredHere)
        try {
          if (type.existsProperty(declared))
            type.dropProperty(declared);
        } catch (final RuntimeException dropFailure) {
          e.addSuppressed(dropFailure);
        }
      // the equivalent index under another name is Neo4j's IndexAlreadyExists, not an equivalent schema rule (issue #13664)
      if (e instanceof EquivalentIndexException equivalent)
        throw CypherSchemaRuleConflicts.equivalentIndex(equivalent, ddl, typeName, Arrays.asList(propertyNames));
      throw e;
    }

    // Build the graph of a vector index now, as SQL CREATE INDEX does by default: only for an index this statement built, and
    // not inside the caller's transaction, whose entries are not on the index pages yet (issue #10438)
    if (ddl.getIndexKind() == CypherDDLStatement.IndexKind.VECTOR && builder.isBuilt() && !builder.isBuiltInCallerTransaction())
      for (final Index bucketIndex : created.getIndexesOnBuckets())
        if (bucketIndex instanceof LSMVectorIndex vectorIndex)
          vectorIndex.buildVectorGraphNow();

    // The declaration made for the index is the index's: SHOW CONSTRAINTS does not list it, DROP INDEX takes it back (#13725)
    if (!declaredHere.isEmpty())
      CypherConstraintRegistry.recordIndexDeclaration(type, created.getName(), declaredHere);

    // The kind a point index was asked for is not in the physical index (an LSM_TREE, the only index ArcadeDB holds over a
    // property set), so it is recorded on the type, under the name of the index (issue #14107). Only for an index this
    // statement BUILT: an IF NOT EXISTS answered with the index already on the properties (a range one, say) is not
    // relabelled by the request it satisfied
    if (builder.isBuilt())
      CypherIndexKinds.record(type, created.getName(), ddl.getIndexKind());

    // an index the builder did not build was there before the statement, whatever kind the statement asked for: it is not
    // counted as added, and a failure later in the statement does not drop it
    return new BuiltIndex(created, existedBefore || !builder.isBuilt(), typeName, declaredHere);
  }

  /**
   * Turns the builder into the one of the index kind the statement asks for, configured from the metadata its OPTIONS were
   * translated into. The metadata is also the request IF NOT EXISTS compares an existing index with, so an index already on
   * the property with other settings is reported rather than taken for the one asked for (#5765).
   */
  private static TypeIndexBuilder withIndexKind(final TypeIndexBuilder builder, final CypherDDLStatement.IndexKind kind,
      final JSONObject metadata) {
    switch (kind) {
    case VECTOR: {
      final TypeLSMVectorIndexBuilder vectorBuilder = (TypeLSMVectorIndexBuilder) builder.withType(Schema.INDEX_TYPE.LSM_VECTOR);
      try {
        vectorBuilder.withMetadata(metadata);
      } catch (final IndexException | IllegalArgumentException e) {
        throw new CommandParsingException("Invalid vector index OPTIONS: " + e.getMessage(), e);
      }
      vectorBuilder.withUserMetadata(metadata);
      return vectorBuilder;
    }
    case FULLTEXT:
    case TEXT: {
      final TypeFullTextIndexBuilder ftBuilder = builder.withType(Schema.INDEX_TYPE.FULL_TEXT).withFullTextType();
      if (!metadata.isEmpty()) {
        try {
          ftBuilder.withMetadata(metadata);
        } catch (final IndexException | IllegalArgumentException e) {
          throw new CommandParsingException("Invalid full-text index OPTIONS: " + e.getMessage(), e);
        }
        ftBuilder.withUserMetadata(metadata);
      }
      return ftBuilder;
    }
    default:
      return builder.withType(Schema.INDEX_TYPE.LSM_TREE);
    }
  }

  /** The OPTIONS of a CREATE INDEX, evaluated against the statement's parameters: a map literal or a {@code $parameter}. */
  private Object evaluateIndexOptions(final CypherDDLStatement ddl, final Map<String, Object> parameters) {
    if (ddl.getOptions() == null)
      return null;
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setInputParameters(parameters);
    return EXPRESSION_EVALUATOR.evaluate(ddl.getOptions(), new ResultInternal(), context);
  }

  /**
   * The number of dimensions of the first vector the type's records (polymorphic) hold in {@code propertyName}, for a
   * {@code CREATE VECTOR INDEX} that does not name it (issue #10863), or -1 when the type does not exist or no record holds a
   * vector there. The walk stops at the first vector: a record whose vector has another length is left out of the index by its
   * build, as it is for an index whose statement named the dimensions. A type whose records hold no vector there is read
   * whole before the index is created to take its dimensions from its first vector (issue #10915): a DDL cost, paid only by a
   * statement that does not name the dimensions.
   */
  private int dimensionsOfExistingVectors(final Schema schema, final String typeName, final String propertyName) {
    if (!schema.existsType(typeName))
      return -1;
    final Iterator<Record> it = database.iterateType(typeName, true);
    while (it.hasNext()) {
      if (!(it.next() instanceof Document doc))
        continue;
      final int length = vectorLength(doc.get(propertyName));
      if (length > 0)
        return length;
    }
    return -1;
  }

  /**
   * The number of dimensions of {@code value} when it is a vector - an array of primitive numbers, or an array or a list of
   * numbers - or -1. Read off the shape, without converting the value or throwing for one that is no vector, so a walk over
   * records that hold something else in the property costs neither an allocation nor an exception per record. A string is no
   * vector here, though {@link VectorUtils#toFloatArray(Object)} parses one written as text: '3' is not a vector of one
   * dimension.
   */
  private static int vectorLength(final Object value) {
    return switch (value) {
      case float[] a -> a.length;
      case double[] a -> a.length;
      case long[] a -> a.length;
      case int[] a -> a.length;
      case Object[] a -> a.length > 0 && a[0] instanceof Number ? a.length : -1;
      case List<?> l -> !l.isEmpty() && l.getFirst() instanceof Number ? l.size() : -1;
      case null, default -> -1;
    };
  }

  /**
   * Walks the type's records (polymorphic) and returns the {@link Type} that matches the Java class of every non-null value
   * of {@code propertyName}. Returns {@code null} if no record sets the property, or when the values do not share one type
   * (in which case the property stays undeclared and the index falls back to the canonical STRING keys). Used by the Cypher
   * existence constraints ({@code IS NOT NULL}, {@code IS NODE KEY}), which need a declared property to make it mandatory, to
   * preserve numeric properties on an already-populated type (issue #4222); {@code CREATE INDEX} and a uniqueness constraint
   * no longer declare the property at all (issue #11579).
   * <p>
   * The whole type is read, not a prefix of it: the first value alone used to decide, so {@code 3} followed by {@code 2.5}
   * declared the property {@code INTEGER}, narrowed the float to {@code 2} in every index key, and made range predicates lose
   * the record (issue #8999). Integers of different widths settle on the widest, a {@code FLOAT} and a {@code DOUBLE} on
   * {@code DOUBLE}; integers mixed with floating point numbers, a {@code DECIMAL} with anything else, or a number with a string
   * have no single type that holds every value, so there is none. The scan stops at the first value that disagrees.
   * <p>
   * Temporal values are the one case where the Java class alone is not enough:
   * {@link Type#getTypeByClass} maps every temporal class onto the millisecond {@link Type#DATETIME},
   * while an <em>undeclared</em> temporal property is serialized at the precision of each value
   * (see {@code BinaryTypes.getTypeFromValue}). Declaring {@code DATETIME} would therefore silently
   * truncate to milliseconds every write made after the constraint was created, on a property whose
   * existing rows carry microseconds or nanoseconds (issue #7164). So when the kind is temporal the scan declares the widest
   * precision the data actually holds. Milliseconds stay the floor - a value that
   * happens to land on a whole second must not declare the property {@code DATETIME_SECOND} and
   * truncate the millisecond writes ArcadeDB has always accepted by default. The sweep stops as soon as it sees
   * nanoseconds (nothing can widen it further).
   * <p>
   * The scan is unconditional, so constraining a column on a very large type costs one extra sequential scan on top of the
   * index build - deliberately, because the alternative is silently narrowing or truncating values that are already persisted.
   * If a slow {@code CREATE CONSTRAINT} on a huge type ever needs to be cut down, this is the place, and anything that
   * reintroduces a bound reintroduces the narrowing of issues #7164 and #8999 with it.
   */
  private Type inferPropertyTypeFromExistingData(final String typeName, final String propertyName) {
    try {
      final Iterator<Record> it = database.iterateType(typeName, true);
      ChronoUnit temporalPrecision = null;
      Type settled = null;
      while (it.hasNext()) {
        final Record record = it.next();
        if (!(record instanceof Document doc))
          continue;
        // NO has() GUARD: get() ALREADY ANSWERS null FOR AN ABSENT PROPERTY, AND EACH OF THE TWO MAKES ITS OWN PASS
        // OVER THE RECORD BUFFER - ASKING TWICE DOUBLED THE COST OF EVERY RECORD IN THE UNCAPPED SWEEP
        final Object value = doc.get(propertyName);
        if (value == null)
          continue;

        final ChronoUnit precision = DateUtils.getPrecisionFromValue(value);

        if (precision != null) {
          if (settled != null)
            // a temporal value next to a value of another kind
            return null;
          // MILLIS IS THE FLOOR: NEVER NARROW BELOW THE DEFAULT DATETIME PRECISION
          final ChronoUnit valuePrecision = precision.compareTo(ChronoUnit.MILLIS) < 0 ? precision : ChronoUnit.MILLIS;
          if (temporalPrecision == null || valuePrecision.compareTo(temporalPrecision) < 0)
            temporalPrecision = valuePrecision;
          if (temporalPrecision == ChronoUnit.NANOS)
            break;
          continue;
        }

        if (temporalPrecision != null)
          // a value that is no temporal next to temporal ones reads as an unreadable date, which an index keys under null
          // (issue #8090): it neither resets the kind nor narrows the precision. A temporal value that comes AFTER a value of
          // another kind is not skipped the same way: the first kind settled the type, so there is no DATETIME to fall back to
          continue;

        final Type valueType;
        try {
          valueType = Type.getTypeByClass(value.getClass());
        } catch (final IllegalArgumentException ignored) {
          // Unknown Java class for the value; leave the property undeclared and let the index
          // fall back to STRING serialisation.
          return null;
        }

        if (valueType == null)
          // a class no type is registered for (a LocalDate, say): the values that follow must not settle the declaration
          return null;

        if (settled == null) {
          settled = valueType;
          continue;
        }
        if (settled == valueType)
          continue;

        if (isIntegral(settled) && isIntegral(valueType))
          settled = widerIntegral(settled, valueType);
        else if (isBinaryFloatingPoint(settled) && isBinaryFloatingPoint(valueType))
          settled = Type.DOUBLE;
        else
          // integers next to floating point numbers, or any other pair of kinds: no single type holds both, and picking
          // one narrows or rejects the other (issue #8999)
          return null;
      }

      if (temporalPrecision != null)
        return Type.getByBinaryType(DateUtils.getBestBinaryTypeForPrecision(temporalPrecision));
      return settled;
    } catch (final Exception ignored) {
      // If iteration fails for any reason (e.g. schema in transient state) just skip inference.
    }
    return null;
  }

  private static boolean isIntegral(final Type type) {
    return type == Type.BYTE || type == Type.SHORT || type == Type.INTEGER || type == Type.LONG;
  }

  private static boolean isBinaryFloatingPoint(final Type type) {
    return type == Type.FLOAT || type == Type.DOUBLE;
  }

  private static Type widerIntegral(final Type a, final Type b) {
    return integralRank(a) >= integralRank(b) ? a : b;
  }

  private static int integralRank(final Type type) {
    return switch (type) {
      case BYTE -> 0;
      case SHORT -> 1;
      case INTEGER -> 2;
      case LONG -> 3;
      default -> throw new IllegalArgumentException("Not an integral type: " + type);
    };
  }

  /**
   * Drops the index by its name. An unknown name raises unless {@code IF EXISTS} is given: {@code Schema.dropIndex} returns
   * silently on it, which reported a removal that never happened (#9705). The index a constraint created is refused, as in
   * Neo4j: dropping it alone would leave the constraint listed with nothing enforcing it.
   */
  private void executeDropIndex(final CypherDDLStatement ddl, final Schema schema, final QueryStatistics stats) {
    final String indexName = ddl.getConstraintName();
    final MultiTypeIndexes.Entry logical = MultiTypeIndexes.find(schema, indexName);
    if (logical != null) {
      // the indexes the statement built go with the name; one that was there before it stays
      // the type of each owned index is read before the drop: only its marker is the dropped index's (#13725)
      final List<String> ownedTypes = new ArrayList<>(logical.owned().size());
      for (final String owned : logical.owned())
        ownedTypes.add(CypherConstraintRegistry.indexTypeName(schema, owned));
      MultiTypeIndexes.drop(schema, logical);
      for (int i = 0; i < ownedTypes.size(); i++) {
        final String owned = logical.owned().get(i);
        // a member index an earlier, failed, drop of the same name took already: its marker is on one of the labels
        final String ownedType = ownedTypes.get(i) != null ?
            ownedTypes.get(i) :
            CypherConstraintRegistry.typeHoldingIndexDeclaration(schema, logical.labels(), owned);
        CypherConstraintRegistry.releaseIndexDeclaration(schema, ownedType, owned);
      }
      stats.incIndexesRemoved();
      return;
    }
    if (!schema.existsIndex(indexName) && schema.getEmbedded().getUnavailableIndex(indexName) == null) {
      // The index a constraint enforces through is listed under the constraint's name (SHOW INDEXES), and refused like any index
      // a constraint owns, IF EXISTS or not, as Neo4j does (issue #13724)
      if (CypherConstraintRegistry.enforcesThroughIndex(schema, indexName))
        throw new IndexDropFailedException("Unable to drop index: Index belongs to constraint: `" + indexName + "`");
      if (ddl.isIfExists())
        return;
      // Neo4j's failure and words (issue #13686): a Bolt client tells a failed drop from a statement the schema cannot answer
      throw new IndexDropFailedException("Unable to drop index called `" + indexName + "`. There is no such index.");
    }
    final String owner = CypherConstraintRegistry.findIndexOwner(schema, indexName);
    if (owner != null)
      throw new IndexDropFailedException("Unable to drop index: Index belongs to constraint: `" + owner + "`");
    MultiTypeIndexes.requireNotMember(schema, indexName);
    // the bucket index of a type index goes with the type index, never alone (#11303)
    TypeIndex.requireNotABucketIndex(schema, indexName);
    final String indexTypeName = CypherConstraintRegistry.indexTypeName(schema, indexName);
    schema.dropIndex(indexName);
    // a declaration the index made for itself goes with it (issue #13725)
    CypherConstraintRegistry.releaseIndexDeclaration(schema, indexTypeName, indexName);
    // and so does the kind it was created with, recorded on the type it was on (issue #14107)
    CypherIndexKinds.forget(schema, indexTypeName, indexName);
    stats.incIndexesRemoved();
  }

  /**
   * Get the shared ExpressionEvaluator instance.
   * This is used by other components that need access to the evaluator.
   *
   * @return the shared expression evaluator
   */
  public static ExpressionEvaluator getExpressionEvaluator() {
    return EXPRESSION_EVALUATOR;
  }

  /**
   * Converts positional parameters (Object...) to named parameters map.
   * Uses parameter names like $0, $1, $2, etc.
   *
   * @param parameters positional parameters
   * @return named parameters map
   */
  private Map<String, Object> convertPositionalParameters(final Object... parameters) {
    final Map<String, Object> namedParams = new HashMap<>();
    if (parameters != null && parameters.length > 0) {
      // Cypher uses named parameters, so treat varargs as alternating key-value pairs
      // e.g., database.query("cypher", "RETURN $x", "x", 10) → {"x": 10}
      if (parameters.length % 2 != 0) {
        throw new IllegalArgumentException(
            "Parameters must be provided as key-value pairs (e.g., \"paramName\", paramValue). Found " +
                parameters.length + " arguments.");
      }
      for (int i = 0; i < parameters.length; i += 2) {
        final Object key = parameters[i];
        if (!(key instanceof String)) {
          throw new IllegalArgumentException(
              "Parameter name at index " + i + " must be a String, but got: " +
                  (key != null ? key.getClass().getName() : "null"));
        }
        namedParams.put((String) key, parameters[i + 1]);
      }
    }
    return namedParams;
  }
}
