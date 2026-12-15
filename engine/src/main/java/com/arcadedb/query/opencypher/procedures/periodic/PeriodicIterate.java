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
package com.arcadedb.query.opencypher.procedures.periodic;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.control.DoWhen;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * {@code apoc.periodic.iterate(cypherIterate, cypherAction, config)} (issue #14009): runs {@code cypherAction} for every row {@code cypherIterate} answers, in
 * transactions of {@code batchSize} rows (10000 by default), and answers one row of statistics.
 * <p>
 * The columns of an iterate row are the statistics APOC yields - {@code batches}, {@code total}, ... - and nothing else: the
 * parameters of the action are handed to the action statement (the {@code params} of the config are the {@code $k} of the
 * action), but they are not output columns, and asking for one is a syntax error, as in Neo4j. A batch that fails
 * is rolled back and counted ({@code failedBatches}, {@code failedOperations}, {@code errorMessages}); the others stay committed, and {@code retries} runs a failed
 * batch again that many more times. {@code parallel} and {@code concurrency} are accepted and ignored: the batches run one after the other.
 * <p>
 * It needs the implicit transaction of the call, which it commits before the first batch (what the call wrote so far stays) and begins again once the last batch
 * is done: a transaction the caller opened cannot be committed batch by batch, so it is refused.
 */
public class PeriodicIterate implements CypherProcedure {
  public static final String NAME = "periodic.iterate";

  private static final long    DEFAULT_BATCH_SIZE = 10_000L;
  private static final Pattern UNWIND_BATCH       = Pattern.compile("UNWIND\\s+[{$]_batch\\}?\\s+AS\\s+", Pattern.CASE_INSENSITIVE | Pattern.MULTILINE | Pattern.DOTALL);

  /** How the rows of a batch reach the action, as APOC's {@code batchMode}. */
  private enum BatchMode {
    BATCH, SINGLE, BATCH_SINGLE
  }

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Runs the action statement for every row of the iterate statement, in transactions of batchSize rows";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("batches", "total", "timeTaken", "committedOperations", "failedOperations", "failedBatches", "retries", "errorMessages", "batch", "operations",
        "wasTerminated", "failedParams", "updateStatistics");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  @Override
  public boolean commitsInBatches() {
    return true;
  }

  /** The statements run with the caller's privileges: a call declares what the two statements it is given can run, as {@code apoc.do.when} does. */
  @Override
  public void collectWriteOperations(final List<Expression> arguments, final Set<OperationType> operations) {
    if (arguments.size() < 2)
      return;
    DoWhen.collectBranchOperations(arguments.get(0), operations);
    DoWhen.collectBranchOperations(arguments.get(1), operations);
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final String iterate = requireStatement(args[0], "cypherIterate");
    final String action = requireStatement(args[1], "cypherAction");
    final Map<String, Object> config = optionalMapArgOrRefuse(args, 2, "config");
    final long batchSize = longConfig(config, "batchSize", DEFAULT_BATCH_SIZE);
    if (batchSize < 1)
      throw new CommandSemanticException(NAME + "(): batchSize must be at least 1, got " + batchSize);
    // a negative count runs the batch once, as APOC does (retries: -1 commits the batch), not zero times
    final long retries = Math.max(0L, longConfig(config, "retries", 0L));
    final Map<String, Object> params = config.get("params") instanceof Map<?, ?> map ? castMap(map) : Map.of();
    final BatchMode batchMode = batchMode(config);

    final Database database = context.getDatabase();
    commitWhatTheCallWrote(database, NAME);

    final long started = System.nanoTime();
    final QueryEngine engine = database.getQueryEngine("opencypher");
    final boolean iterateIdempotent = engine.analyze(iterate).isIdempotent();

    long batches = 0;
    long total = 0;
    long committedOperations = 0;
    long failedOperations = 0;
    long failedBatches = 0;
    long retried = 0;
    long committedBatches = 0;
    final Map<String, Long> operationErrors = new LinkedHashMap<>();
    final Map<String, Long> batchErrors = new LinkedHashMap<>();
    final Map<String, Long> failedParams = new LinkedHashMap<>();
    final QueryStatistics statistics = new QueryStatistics();

    final List<Map<String, Object>> batch = new ArrayList<>();
    // The rows of a batch are held until it is run: charged to the operation's heap limits, and given back batch by batch
    final OperationHeapLimit limit = OperationHeapLimit.of(context, NAME + "()");
    try (final ResultSet rows = iterateIdempotent ? database.query("opencypher", iterate, params) : database.command("opencypher", iterate, params)) {
      boolean more = true;
      while (more) {
        checkDeadline(context, NAME);
        batch.clear();
        limit.release();
        while (batch.size() < batchSize && (more = rows.hasNext())) {
          final Map<String, Object> row = new HashMap<>(rows.next().toPropertyMap(false));
          batch.add(row);
          limit.add(batch.size(), row);
        }
        if (batch.isEmpty() && batches > 0)
          break;
        batches++;
        total += batch.size();
        String error = null;
        for (long attempt = 0; attempt <= retries; attempt++) {
          checkDeadline(context, NAME);
          error = runBatch(database, action, batchMode, params, batch, statistics);
          if (error == null)
            break;
          // every failed attempt counts its operations as failed, as APOC does (a batch of 1 retried twice reports 3)
          failedOperations += batch.size();
          operationErrors.merge(error, 1L, Long::sum);
          if (attempt < retries)
            retried++;
        }
        if (error == null) {
          committedOperations += batch.size();
          committedBatches++;
        } else {
          failedBatches++;
          batchErrors.merge(error, 1L, Long::sum);
        }
      }
    }

    final long operationsTotal = total;
    final ResultInternal row = new ResultInternal();
    row.setProperty("batches", batches);
    row.setProperty("total", total);
    row.setProperty("timeTaken", (System.nanoTime() - started) / 1_000_000_000L);
    row.setProperty("committedOperations", committedOperations);
    row.setProperty("failedOperations", failedOperations);
    row.setProperty("failedBatches", failedBatches);
    row.setProperty("retries", retried);
    row.setProperty("errorMessages", new LinkedHashMap<String, Object>(operationErrors));
    row.setProperty("batch", counts(batches, committedBatches, failedBatches, batchErrors));
    row.setProperty("operations", counts(operationsTotal, committedOperations, failedOperations, operationErrors));
    row.setProperty("wasTerminated", false);
    row.setProperty("failedParams", new LinkedHashMap<String, Object>(failedParams));
    row.setProperty("updateStatistics", statistics(statistics));
    return Stream.of(row);
  }

  /** One batch in a transaction of its own; null when it committed, the message of what failed otherwise (the batch is rolled back). */
  private static String runBatch(final Database database, final String action, final BatchMode mode, final Map<String, Object> params,
      final List<Map<String, Object>> batch, final QueryStatistics total) {
    final QueryStatistics own = new QueryStatistics();
    database.begin();
    // The transaction of THIS batch: a commit that failed after its first phase has already removed it, and what is open then is the enclosing transaction, which is not ours to roll back
    final TransactionContext batchTransaction = ((DatabaseInternal) database).getTransaction();
    try {
      // an empty iterate is one batch of nothing: no statement to run
      if (batch.isEmpty()) {
        // nothing
      } else if (mode == BatchMode.SINGLE)
        for (final Map<String, Object> row : batch)
          runStatement(database, withColumnsAsVariables(action, row, params), own);
      else
        runStatement(database, withTheBatch(action, mode, params, batch), own);
      database.commit();
    } catch (final Throwable e) {
      if (database.isTransactionActive() && ((DatabaseInternal) database).getTransactionIfExists() == batchTransaction)
        database.rollback();
      final String message = e.getMessage();
      return message != null ? message : e.getClass().getSimpleName();
    }
    total.add(own);
    return null;
  }

  /** A statement and its parameters. */
  private record Prepared(String statement, Map<String, Object> params) {
  }

  /** SINGLE: the columns of the iterate row are VARIABLES of the action (CREATE (:L {x: x})), bound by a WITH ahead of it, next to the config params ($k). */
  private static Prepared withColumnsAsVariables(final String action, final Map<String, Object> row, final Map<String, Object> params) {
    final Map<String, Object> actionParams = new HashMap<>(params);
    final StringBuilder statement = new StringBuilder();
    int i = 0;
    for (final Map.Entry<String, Object> column : row.entrySet()) {
      String parameter = "__periodic_column_" + i++;
      // never over a parameter the config passed under the same name
      while (actionParams.containsKey(parameter))
        parameter = "_" + parameter;
      actionParams.put(parameter, column.getValue());
      statement.append(statement.isEmpty() ? "WITH " : ", ").append('$').append(parameter).append(" AS ").append(Identifier.quote(column.getKey()));
    }
    statement.append(statement.isEmpty() ? "" : " ").append(action);
    return new Prepared(statement.toString(), actionParams);
  }

  /** BATCH and BATCH_SINGLE: the rows of the batch are the parameter {@code $_batch}; BATCH unwinds it ahead of the action unless the action does. */
  private static Prepared withTheBatch(final String action, final BatchMode mode, final Map<String, Object> params, final List<Map<String, Object>> batch) {
    final Map<String, Object> actionParams = new HashMap<>(params);
    actionParams.put("_batch", batch);
    if (mode == BatchMode.BATCH_SINGLE || UNWIND_BATCH.matcher(action).find())
      return new Prepared(action, actionParams);
    final StringBuilder statement = new StringBuilder("UNWIND $_batch AS _batch");
    String separator = " WITH ";
    for (final String column : batch.getFirst().keySet()) {
      statement.append(separator).append("_batch.").append(Identifier.quote(column)).append(" AS ").append(Identifier.quote(column));
      separator = ", ";
    }
    return new Prepared(statement.append(' ').append(action).toString(), actionParams);
  }

  private static void runStatement(final Database database, final Prepared prepared, final QueryStatistics own) {
    try (final ResultSet rs = database.command("opencypher", prepared.statement(), prepared.params())) {
      while (rs.hasNext())
        rs.next();
      rs.getStatistics().ifPresent(own::add);
    }
  }

  private static BatchMode batchMode(final Map<String, Object> config) {
    final Object value = config.get("batchMode");
    if (value == null)
      return BatchMode.BATCH;
    if (value instanceof String text)
      for (final BatchMode mode : BatchMode.values())
        if (mode.name().equals(text.toUpperCase(Locale.ROOT)))
          return mode;
    throw new CommandSemanticException(NAME + "(): the config entry batchMode must be BATCH, SINGLE or BATCH_SINGLE, got " + value);
  }

  /** The command's own deadline bounds the whole call: each batch and each retry runs commands that start a deadline of their own, so the loop has to look at the one it was given. */
  static void checkDeadline(final CommandContext context, final String procedure) {
    if (System.currentTimeMillis() > context.getCommandDeadline())
      throw new TimeoutException(procedure + "(): the command exceeded the " + context.getCommandDeadlineDescription());
  }

  private static Map<String, Object> statistics(final QueryStatistics statistics) {
    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("nodesCreated", (long) statistics.getNodesCreated());
    map.put("nodesDeleted", (long) statistics.getNodesDeleted());
    map.put("relationshipsCreated", (long) statistics.getRelationshipsCreated());
    map.put("relationshipsDeleted", (long) statistics.getRelationshipsDeleted());
    map.put("propertiesSet", (long) statistics.getPropertiesSet());
    map.put("labelsAdded", (long) statistics.getLabelsAdded());
    map.put("labelsRemoved", (long) statistics.getLabelsRemoved());
    return map;
  }

  private static Map<String, Object> counts(final long total, final long committed, final long failed, final Map<String, Long> errors) {
    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("total", total);
    map.put("committed", committed);
    map.put("failed", failed);
    map.put("errors", new LinkedHashMap<String, Object>(errors));
    return map;
  }

  /**
   * The batches of a call commit from the implicit transaction of the statement: refuses a transaction the caller opened, and commits what the call wrote so far
   * (as a batch of {@code CALL { } IN TRANSACTIONS} does, the batches do not see the statement's uncommitted writes) before beginning an implicit transaction again.
   */
  static void commitWhatTheCallWrote(final Database database, final String procedure) {
    final DatabaseInternal internal = (DatabaseInternal) database;
    final TransactionContext tx = internal.getTransactionIfExists();
    if (internal.getNestedTransactions() != 1 || tx == null || !tx.isActive() || !tx.isImplicit())
      throw new ImplicitTransactionRequiredException(procedure + "() commits batch by batch and cannot run inside a transaction the caller opened: run it as its own statement");
    final Database.TRANSACTION_ISOLATION_LEVEL isolation = tx.getIsolationLevel();
    if (!tx.hasChangedNothing()) {
      database.commit();
      database.begin(isolation);
      internal.getTransaction().setImplicit(true);
    }
  }

  private static String requireStatement(final Object value, final String name) {
    if (!(value instanceof String statement))
      throw new CommandSemanticException(NAME + "(): " + name + " must be a string, got " + (value == null ? "null" : value.getClass().getSimpleName()));
    return statement;
  }

  private static long longConfig(final Map<String, Object> config, final String key, final long defaultValue) {
    final Object value = config.get(key);
    if (value == null)
      return defaultValue;
    if (value instanceof Number number && number.doubleValue() == number.longValue())
      return number.longValue();
    throw new CommandSemanticException(NAME + "(): the config entry " + key + " must be a whole number, got " + value);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> castMap(final Map<?, ?> map) {
    return (Map<String, Object>) map;
  }
}
