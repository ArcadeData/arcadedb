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
package com.arcadedb.query.sql;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.QueryMetricsRecorder;
import com.arcadedb.database.QueryTracer;
import com.arcadedb.database.RID;
import com.arcadedb.database.ReadOnlyScope;
import com.arcadedb.database.StatementSavepoint;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.sql.SQLLibraryFunctionWrites;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.literal.LiteralParameterizer.Lookup;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SQLFunction;
import com.arcadedb.query.sql.executor.SQLMethod;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.method.DefaultSQLMethodFactory;
import com.arcadedb.query.sql.parser.DDLStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.utility.Callable;
import com.arcadedb.utility.MultiIterator;

import com.arcadedb.query.OperationType;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class SQLQueryEngine implements QueryEngine {
  public static final String                    ENGINE_NAME             = "sql";
  public static final Set<String>               RESERVED_VARIABLE_NAMES = Set.of(
      "parent", "current", "depth",
      "path", "stack");
  protected final     DatabaseInternal          database;
  protected final     DefaultSQLFunctionFactory functions;
  protected final     DefaultSQLMethodFactory   methods;

  public static class SQLQueryEngineFactory implements QueryEngineFactory {
    @Override
    public String getLanguage() {
      return ENGINE_NAME;
    }

    @Override
    public QueryEngine getInstance(final DatabaseInternal database) {
      return new SQLQueryEngine(database);
    }
  }

  protected SQLQueryEngine(final DatabaseInternal database) {
    this.database = database;
    this.functions = DefaultSQLFunctionFactory.getInstance();
    this.methods = DefaultSQLMethodFactory.getInstance();
  }

  @Override
  public String getLanguage() {
    return ENGINE_NAME;
  }

  /**
   * A statement that parsed but is chained or nested so deeply that building its plan overflows the thread stack
   * (a 10,000 element chain of property accesses, array selectors or method calls): refuse it with an ArcadeDB
   * exception that says why instead of letting the raw Error leave the query call (#9050). The catch sits at the top of
   * the stack, after every {@code finally} block of the execution has unwound, so building the exception is safe.
   * It covers building the plan only: {@code execute} returns a lazy result set, so an overflow raised later while
   * iterating it is not converted. Every {@code statement.execute} in this class goes through one of the
   * {@code executeGuarded} overloads (plain methods, no lambda, so the query hot path stays allocation free).
   */
  private static CommandSQLParsingException tooDeep(final StackOverflowError e) {
    return new CommandSQLParsingException(
        "The statement is nested or chained too deeply to be executed (the thread stack overflowed while building the plan)", e);
  }

  // The overloads without a context serve query() and analyze().execute(), which the MCP command tool runs writes through: a
  // write there is a statement of the caller's transaction like one of command() (issue #10194). writeScope() answers null for
  // an idempotent statement, so the read path pays one virtual call. The four overloads below are the same block around different
  // execute calls (no lambda, see above): a change to one is a change to all of them.
  private static ResultSet executeGuarded(final Statement statement, final Database database, final Map<String, Object> parameters) {
    final TransactionContext tx = writeScope(statement, database);
    final long writesBefore = tx != null ? tx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = tx != null ? tx.beginStatement() : null;
    try {
      return statement.execute(database, parameters);
    } catch (final StackOverflowError e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw tooDeep(e);
    } catch (final RuntimeException | Error e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw e;
    } finally {
      if (tx != null)
        tx.endStatement(savepoint);
    }
  }

  private static ResultSet executeGuarded(final Statement statement, final Database database, final Object[] parameters) {
    final TransactionContext tx = writeScope(statement, database);
    final long writesBefore = tx != null ? tx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = tx != null ? tx.beginStatement() : null;
    try {
      return statement.execute(database, parameters);
    } catch (final StackOverflowError e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw tooDeep(e);
    } catch (final RuntimeException | Error e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw e;
    } finally {
      if (tx != null)
        tx.endStatement(savepoint);
    }
  }

  private static ResultSet executeGuarded(final Statement statement, final Database database, final Map<String, Object> parameters,
      final CommandContext context) {
    final TransactionContext tx = writeScope(statement, database);
    final long writesBefore = tx != null ? tx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = tx != null ? tx.beginStatement() : null;
    try {
      return statement.execute(database, parameters, context);
    } catch (final StackOverflowError e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw tooDeep(e);
    } catch (final RuntimeException | Error e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw e;
    } finally {
      if (tx != null)
        tx.endStatement(savepoint);
    }
  }

  private static ResultSet executeGuarded(final Statement statement, final Database database, final Object[] parameters,
      final CommandContext context) {
    final TransactionContext tx = writeScope(statement, database);
    final long writesBefore = tx != null ? tx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = tx != null ? tx.beginStatement() : null;
    try {
      return statement.execute(database, parameters, context);
    } catch (final StackOverflowError e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw tooDeep(e);
    } catch (final RuntimeException | Error e) {
      refuseCommitOfHalfAppliedStatement(tx, savepoint, writesBefore, e);
      throw e;
    } finally {
      if (tx != null)
        tx.endStatement(savepoint);
    }
  }

  /**
   * The transaction a write statement joins, or {@code null} when the statement cannot leave a half-applied write in one: a
   * read, or a write that owns an implicit transaction of its own, which is rolled back whole when the statement fails.
   */
  private static TransactionContext writeScope(final Statement statement, final Database database) {
    if (statement.isIdempotent() || !database.isTransactionActive() || !(database instanceof DatabaseInternal internal))
      return null;
    return internal.getTransaction();
  }

  /** See {@link TransactionContext#statementFailed}: a statement failed in the caller's transaction (issues #10194, #10346). */
  private static void refuseCommitOfHalfAppliedStatement(final TransactionContext tx, final StatementSavepoint savepoint,
      final long writesBefore, final Throwable cause) {
    if (tx != null)
      tx.statementFailed(savepoint, writesBefore, cause);
  }

  @Override
  public ResultSet query(final String query, ContextConfiguration configuration, final Map<String, Object> parameters) {
    final Lookup<Statement> lookup = parseParameterized(query);
    final Statement statement = lookup.statement();
    if (!statement.isIdempotent() || !libraryFunctionWrites(statement).isEmpty())
      throw new QueryNotIdempotentException("Query '" + query + "' is not idempotent");

    final Map<String, Object> bound = lookup.mergeParameters(parameters);
    statement.checkParametersBound(bound);
    final Statement executed = statement.withProfiledResultSetLimit(database, bound);
    final BasicCommandContext root = readOnlyRoot(statement);
    return root != null ? executeGuarded(executed, database, bound, root) : executeGuarded(executed, database, bound);
  }

  /**
   * The context a query that calls library functions runs under: it tells the functions that the statement only reads, so the
   * scripts among them run in a {@link ReadOnlyScope}. It holds no database, so the statement resolves its budgets and settings as
   * it does with no context at all. {@code null} for a statement that calls none, which runs with the context it makes for itself.
   */
  private static BasicCommandContext readOnlyRoot(final Statement statement) {
    return statement.getDottedFunctionNames().length == 0 ? null : new BasicCommandContext().setReadOnly(true);
  }

  @Override
  public ResultSet query(final String query, ContextConfiguration configuration, final Object... parameters) {
    final Lookup<Statement> lookup = parseParameterized(query);
    final Statement statement = lookup.statement();
    if (!statement.isIdempotent() || !libraryFunctionWrites(statement).isEmpty())
      throw new QueryNotIdempotentException("Query '" + query + "' is not idempotent");

    statement.checkPositionalParameterCount(parameters == null ? 0 : parameters.length);
    final BasicCommandContext root = readOnlyRoot(statement);
    if (lookup.parameters() != null) {
      final Map<String, Object> bound = lookup.mergeParameters(positionalParameters(parameters));
      final Statement executed = statement.withProfiledResultSetLimit(database, bound);
      return root != null ? executeGuarded(executed, database, bound, root) : executeGuarded(executed, database, bound);
    }
    final Statement executed = statement.withProfiledResultSetLimit(database, parameters);
    return root != null ? executeGuarded(executed, database, parameters, root) : executeGuarded(executed, database, parameters);
  }

  @Override
  public ResultSet command(final String query, final ContextConfiguration configuration, final Map<String, Object> parameters) {
    final Lookup<Statement> lookup = parseParameterized(query);
    final Statement statement = lookup.statement();
    final Map<String, Object> bound = lookup.mergeParameters(parameters);
    statement.checkParametersBound(bound);
    final Statement executed = statement.withProfiledResultSetLimit(database, bound);

    final DatabaseInternal executionDatabase = executionDatabase();
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(executionDatabase);
    context.setInputParameters(bound);
    context.setConfiguration(configuration);

    return executeGuarded(executed, executionDatabase, bound, context);
  }

  /**
   * Like {@link #command(String, ContextConfiguration, Map)}, but also seeds the execution's {@link CommandContext}
   * with {@code variables}, resolvable in the statement as {@code $name}. {@code parameters} alone cannot do that:
   * it only feeds {@link CommandContext#setInputParameters}, which backs {@code :name}/{@code ?} bind parameters -
   * a store {@code SuffixIdentifier}'s {@code $name} resolution never consults, since that reads exclusively from
   * {@link CommandContext#getVariable}. A caller that wants a bound value navigable as {@code $name.field} - a
   * trigger body binding the record it fired for, for instance - needs this overload; one that only needs
   * {@code :name}/{@code ?} substitution can keep using the {@code parameters}-only form.
   */
  public ResultSet command(final String query, final ContextConfiguration configuration, final Map<String, Object> parameters,
      final Map<String, Object> variables) {
    final Lookup<Statement> lookup = parseParameterized(query);
    final Statement statement = lookup.statement();
    final Map<String, Object> bound = lookup.mergeParameters(parameters);
    statement.checkParametersBound(bound);
    final Statement executed = statement.withProfiledResultSetLimit(database, bound);

    final DatabaseInternal executionDatabase = executionDatabase();
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(executionDatabase);
    context.setInputParameters(bound);
    context.setConfiguration(configuration);
    if (variables != null)
      for (final Map.Entry<String, Object> entry : variables.entrySet())
        context.setVariable(entry.getKey(), entry.getValue());

    return executeGuarded(executed, executionDatabase, bound, context);
  }

  @Override
  public ResultSet command(final String query, ContextConfiguration configuration, final Object... parameters) {
    final Lookup<Statement> lookup = parseParameterized(query);
    final Statement statement = lookup.statement();
    statement.checkPositionalParameterCount(parameters == null ? 0 : parameters.length);
    final DatabaseInternal executionDatabase = executionDatabase();
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(executionDatabase);
    context.setConfiguration(configuration);
    if (lookup.parameters() != null) {
      final Map<String, Object> bound = lookup.mergeParameters(positionalParameters(parameters));
      context.setInputParameters(bound);
      return executeGuarded(statement.withProfiledResultSetLimit(database, bound), executionDatabase, bound, context);
    }
    return executeGuarded(statement.withProfiledResultSetLimit(database, parameters), executionDatabase, parameters, context);
  }

  /**
   * Parses a statement through the statement cache, extracting its literals into generated parameters when the database allows
   * it (issue #8307): the caller binds {@link Lookup#parameters()} with its own.
   */
  private Lookup<Statement> parseParameterized(final String query) {
    try {
      return database.getStatementCache().getParameterized(query);
    } catch (final CommandParsingException e) {
      // The refusal of the text the caller sent, which a surface that conceals the engine's text may answer in full (issue #15765)
      e.setCompiledStatement(query);
      throw e;
    }
  }

  /** Positional parameters keyed the way every statement keys them: by their position, as a string. */
  private static Map<String, Object> positionalParameters(final Object[] parameters) {
    if (parameters == null || parameters.length == 0)
      return null;
    final Map<String, Object> map = new HashMap<>(parameters.length * 2);
    for (int i = 0; i < parameters.length; i++)
      map.put(String.valueOf(i), parameters[i]);
    return map;
  }

  /**
   * The database a statement executes against, and therefore the one {@code CommandContext.getDatabase()} returns.
   * <p>
   * Statements that commit mid-execution - {@code TRUNCATE TYPE}/{@code BUCKET} batching every
   * {@link com.arcadedb.GlobalConfiguration#TRUNCATE_BATCH_SIZE} records <i>when no transaction was active and the
   * statement therefore owns one</i> (issue #6220 - inside a caller's transaction it commits nothing),
   * {@code REBUILD INDEX}, {@code BatchStep} -
   * call {@code commit()} on whatever this returns. Handing them the raw instance means those commits go straight to
   * {@code LocalDatabase.commit()}, which on an HA leader applies the pages locally and never proposes them to Raft:
   * followers then trail by exactly those page versions and the next replicated entry touching one of them fails the
   * version check (#5492).
   * <p>
   * {@code SQLScriptQueryEngine} has always resolved the wrapper for the same reason, which is why the identical
   * statements replicate correctly under {@code sqlscript} and not under {@code sql}. Off HA the wrapper is the
   * instance itself, so this is a no-op there.
   * <p>
   * <b>Which paths must use this:</b> every one that can carry a statement that commits - both {@code command()}
   * overloads and {@code analyze()}'s {@code AnalyzedQuery.execute()}. {@code analyze()} is included because it is
   * not gated on idempotency: the MCP command tool executes writes through it, so it can carry a {@code TRUNCATE}.
   * <p>
   * The two {@code query()} overloads deliberately keep the field. They throw
   * {@link com.arcadedb.exception.QueryNotIdempotentException} before execution for anything non-idempotent, so no
   * statement reaching them can commit, and leaving them alone keeps read traffic - including follower-local reads -
   * resolving exactly as it did before. Add a new entry point that can execute a write, and it belongs on this
   * method; the engine itself is bound to the inner instance
   * ({@code RaftReplicatedDatabase.getQueryEngine} delegates to {@code proxied}), so the field is never the right
   * answer for anything that might commit.
   */
  private DatabaseInternal executionDatabase() {
    return database.getWrappedDatabaseInstance();
  }

  /**
   * What the library functions the statement calls do besides reading: their bodies are not in the statement, so its own
   * classification does not see them. Asked of the database each time, never kept with the statement, which is cached while a
   * function can be defined again. Empty, and free, for a statement that calls none.
   */
  protected Set<OperationType> libraryFunctionWrites(final Statement statement) {
    return SQLLibraryFunctionWrites.of(database, statement.getDottedFunctionNames());
  }

  @Override
  public AnalyzedQuery analyze(final String query) {
    final Lookup<Statement> lookup = parseParameterized(query);
    final Statement statement = lookup.statement();
    final Set<OperationType> libraryWrites = libraryFunctionWrites(statement);
    return new AnalyzedQuery() {
      @Override
      public boolean returnsAcknowledgementOnly() {
        return statement.returnsAcknowledgementOnly();
      }

      @Override
      public boolean isIdempotent() {
        return statement.isIdempotent() && libraryWrites.isEmpty();
      }

      @Override
      public boolean isDDL() {
        return statement.isDDL() || libraryWrites.contains(OperationType.SCHEMA);
      }

      @Override
      public boolean managesItsOwnTransactions() {
        return statement.managesItsOwnTransactions();
      }

      @Override
      public boolean isTransactionControl() {
        return statement.isTransactionControl();
      }

      @Override
      public boolean inspectsTheLocalNode() {
        return statement.inspectsTheLocalNode();
      }

      @Override
      public Set<OperationType> getOperationTypes() {
        final Set<OperationType> own = statement.getOperationTypes();
        if (libraryWrites.isEmpty())
          return own;
        final EnumSet<OperationType> all = EnumSet.noneOf(OperationType.class);
        all.addAll(own);
        all.addAll(libraryWrites);
        return all;
      }

      @Override
      public ResultSet execute(final Map<String, Object> parameters) {
        // Same resolution as command(): this is a third execution entry point, not an analysis-only one.
        // The MCP command tool runs SQL exclusively through here (analyze() once, then execute(); the
        // database.command() fallback is only reached by engines whose execute() returns null), so leaving
        // the raw instance here would keep #5492 open for that caller alone.
        //
        // It is also the only entry point database.query()/command() do not wrap in QueryMetricsRecorder /
        // QueryTracer, and it is not a rare corner - VectorSearch, HybridSearch and the full-text SEARCH_INDEX
        // function all reach SQL exclusively through here (analyzed.execute() never returns null for the "sql"
        // language, so their database.query(...) fallback arm is dead code), so vector, hybrid and full-text
        // search traffic was invisible in arcadedb.query.duration and in traces on every wire protocol
        // (issue #7418). The type mirrors what database.query()/command() would have used for the same
        // statement: idempotent statements as "query", everything else as "command".
        final String type = statement.isIdempotent() ? "query" : "command";
        final String databaseName = database.getName();
        final Map<String, Object> bound = lookup.mergeParameters(parameters);
        statement.checkParametersBound(bound);
        final Statement executed = statement.withProfiledResultSetLimit(database, bound);
        final long start = QueryMetricsRecorder.Holder.startNanos();
        final QueryTracer.Span span = QueryTracer.Holder.begin(databaseName, ENGINE_NAME, type, query);
        try {
          // A statement that writes nothing runs as a query does: the scripts it calls only read, whoever asks (the MCP query tool)
          final BasicCommandContext root = writesNothing() ? readOnlyRoot(statement) : null;
          return root != null ? executeGuarded(executed, executionDatabase(), bound, root)
              : executeGuarded(executed, executionDatabase(), bound);
        } catch (final RuntimeException | Error e) {
          span.error(e);
          throw e;
        } finally {
          span.close();
          QueryMetricsRecorder.Holder.record(start, databaseName, ENGINE_NAME, type);
        }
      }
    };
  }

  public static Object foreachRecord(final Callable<Object, Identifiable> iCallable, Object iCurrent,
      final CommandContext context) {
    if (iCurrent == null)
      return null;

    if (iCurrent instanceof Iterable iterable) {
      iCurrent = iterable.iterator();
    }
    if (MultiValue.isMultiValue(iCurrent) || iCurrent instanceof Iterator) {
      final MultiIterator<Object> result = new MultiIterator<>();
      for (final Object o : MultiValue.getMultiValueIterable(iCurrent, false)) {
        if (MultiValue.isMultiValue(o) || o instanceof Iterator) {
          for (final Object inner : MultiValue.getMultiValueIterable(o, false))
            addRecordIterator(result, iCallable, inner);
        } else
          addRecordIterator(result, iCallable, o);
      }
      return result;
    } else if (iCurrent instanceof Identifiable identifiable) {
      return iCallable.call(identifiable);
    } else if (iCurrent instanceof Result result) {
      return iCallable.call(result.toElement());
    }

    return null;
  }

  /**
   * The per-element rule of {@link #foreachRecord}, shared by the flat and the nested branch so the two cannot drift apart (#14834): a
   * record moves, a result that carries an identity moves by that identity, and any other value has no edges to move along and is skipped.
   */
  private static void addRecordIterator(final MultiIterator<Object> result, final Callable<Object, Identifiable> iCallable,
      final Object element) {
    if (element instanceof Identifiable identifiable)
      result.addIterator(iCallable.call(identifiable));
    else if (element instanceof Result elementResult) {
      final Optional<RID> identity = elementResult.getIdentity();
      if (identity.isPresent())
        result.addIterator(iCallable.call(identity.get()));
    }
  }

  public DefaultSQLFunctionFactory getFunctionFactory() {
    return functions;
  }

  public DefaultSQLMethodFactory getMethodFactory() {
    return methods;
  }

  public SQLFunction getFunction(final String name) {
    SQLFunction sqlFunction = functions.getFunctionInstance(name);
    if (sqlFunction == null) {
      final int pos = name.indexOf(".");
      if (pos > -1) {
        // LOOK INTO UNIFIED FUNCTION REGISTRY (stateless functions: text, math, convert, date, util, etc.) BEFORE THE USER-DEFINED
        // LIBRARIES: a built-in is always the one a call by its name runs
        final StatelessFunction statelessFn = FunctionRegistry.getStateless(name);
        if (statelessFn != null) {
          sqlFunction = new SQLFunctionAbstract(name) {
            @Override
            public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult,
                final Object[] params, final CommandContext context) {
              return statelessFn.execute(params, context);
            }

            @Override
            public int getMinArgs() {
              return statelessFn.getMinArgs();
            }

            @Override
            public int getMaxArgs() {
              return statelessFn.getMaxArgs();
            }

            @Override
            public String getSyntax() {
              return statelessFn.getName() + "(...)";
            }
          };
        } else {
          final String libraryName = name.substring(0, pos);
          final String fnName = name.substring(pos + 1);

          // LOOK INTO USER-DEFINED FUNCTION LIBRARY
          if (database.getSchema().hasFunctionLibrary(libraryName)) {
            final FunctionDefinition function = database.getSchema().getFunction(libraryName, fnName);
            if (function != null) {
              // WRAP LIBRARY FUNCTION TO SQL FUNCTION TO BE EXECUTED BY SQL ENGINE
              sqlFunction = new SQLFunctionAbstract(name) {
                @Override
                public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult,
                    final Object[] params,
                    final CommandContext context) {
                  return ReadOnlyScope.call(function, params, context);
                }

                @Override
                public String getSyntax() {
                  return null;
                }
              };
            }
          }
        }
      }
    }

    if (sqlFunction == null) {
      // a form refused on purpose, the caller's to rewrite: a semantic refusal (HTTP 400), not a server fault (issue #12795)
      if ("distinct".equalsIgnoreCase(name))
        throw new CommandSemanticException(
            "'distinct' is supported only as the whole SELECT projection (e.g. `SELECT distinct(field)` or `SELECT DISTINCT field`), "
                + "not nested inside another function or as the base of a method");
      // its own type, so every protocol reports it as the caller's mistake rather than a server fault (issue #11314)
      throw new UnknownFunctionException(name, "Unknown function name '" + name + "'");
    }

    return sqlFunction;
  }

  public SQLMethod getMethod(final String name) {
    return methods.createMethod(name);
  }

  /**
   * Parses {@code query} through the statement cache of {@code database}, without running it: what a surface that prepares a
   * statement ahead of its execution calls (the PostgreSQL wire, at Parse). A text that does not parse is the refusal of the text
   * the caller sent, marked as {@link #command} marks it (issue #15774, after #15765).
   */
  public Statement parse(final String query, final DatabaseInternal database) {
    try {
      return database.getStatementCache().get(query);
    } catch (final CommandParsingException e) {
      e.setCompiledStatement(query);
      throw e;
    }
  }

  /**
   * Free, and that is why SQL can answer it (issue #6324, item 5): the parse is a {@code StatementCache} lookup that
   * the execution about to follow will repeat with the same key.
   */
  @Override
  public DDLClassification classifyDDL(final String query) {
    return parseParameterized(query).statement() instanceof DDLStatement ? DDLClassification.DDL : DDLClassification.NOT_DDL;
  }

  public static String validateVariableName(String varName) {
    if (varName.startsWith("$"))
      varName = varName.substring(1);

    if (SQLQueryEngine.RESERVED_VARIABLE_NAMES.contains(varName))
      throw new CommandSQLParsingException(varName + " is a reserved variable");

    return varName;
  }
}
