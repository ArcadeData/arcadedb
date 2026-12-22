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
import com.arcadedb.query.OperationType;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.control.DoWhen;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * {@code apoc.periodic.commit(statement, params)} (issue #14009): runs the statement in a transaction of its own again and again until it answers 0, and answers the
 * statistics row. The statement answers one column, a number (a count of the updates it made), and has to contain a {@code LIMIT}, as in APOC; {@code $_count} and
 * {@code $_total} are bound next to the params. A run that fails is rolled back and counted ({@code failedBatches}) and ends the loop. Needs the implicit transaction of the
 * call, as {@link PeriodicIterate} does.
 */
public class PeriodicCommit implements CypherProcedure {
  public static final String NAME = "periodic.commit";

  private static final Pattern LIMIT = Pattern.compile("\\slimit\\s", Pattern.CASE_INSENSITIVE);

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Runs the statement in separate transactions until it answers 0";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("updates", "executions", "runtime", "batches", "failedBatches", "batchErrors", "failedCommits", "commitErrors", "wasTerminated");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  @Override
  public boolean commitsInBatches() {
    return true;
  }

  /** The statement runs with the caller's privileges: a call declares what the statement it is given can run, as {@code apoc.do.when} does. */
  @Override
  public void collectWriteOperations(final List<Expression> arguments, final Set<OperationType> operations) {
    if (arguments.isEmpty())
      return;
    DoWhen.collectBranchOperations(arguments.getFirst(), operations);
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    if (!(args[0] instanceof String statement))
      throw new CommandSemanticException(NAME + "(): the statement must be a string, got " + (args[0] == null ? "null" : args[0].getClass().getSimpleName()));
    if (!LIMIT.matcher(statement).find())
      throw new CommandSemanticException(NAME + "(): the statement must contain a `limit`");
    final Map<String, Object> params = optionalMapArgOrRefuse(args, 1, "params");

    final Database database = context.getDatabase();
    PeriodicIterate.commitWhatTheCallWrote(database, NAME);

    final long started = System.nanoTime();
    long total = 0;
    long updates = 0;
    long executions = 0;
    long batches = 0;
    long failedBatches = 0;
    long failedCommits = 0;
    final Map<String, Object> batchErrors = new LinkedHashMap<>();
    final Map<String, Object> commitErrors = new LinkedHashMap<>();
    do {
      final Map<String, Object> runParams = new HashMap<>(params);
      runParams.put("_count", updates);
      runParams.put("_total", total);
      PeriodicIterate.checkDeadline(context, NAME);
      batches++;
      database.begin();
      // The transaction of THIS run: a commit that failed after its first phase has already removed it, and what is open then is the enclosing transaction, which is not ours to roll back
      final TransactionContext runTransaction = ((DatabaseInternal) database).getTransaction();
      boolean committing = false;
      try {
        updates = numericResult(database, statement, runParams);
        committing = true;
        database.commit();
      } catch (final Throwable e) {
        if (database.isTransactionActive() && ((DatabaseInternal) database).getTransactionIfExists() == runTransaction)
          database.rollback();
        final String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        // As APOC: a statement that failed is a failed batch, a commit that failed is a failed commit
        if (committing) {
          failedCommits++;
          commitErrors.merge(message, 1L, (a, b) -> (Long) a + (Long) b);
        } else {
          failedBatches++;
          batchErrors.merge(message, 1L, (a, b) -> (Long) a + (Long) b);
        }
        updates = 0;
      }
      total += updates;
      if (updates > 0)
        executions++;
    } while (updates > 0);

    final ResultInternal row = new ResultInternal();
    row.setProperty("updates", total);
    row.setProperty("executions", executions);
    row.setProperty("runtime", (System.nanoTime() - started) / 1_000_000_000L);
    row.setProperty("batches", batches);
    row.setProperty("failedBatches", failedBatches);
    row.setProperty("batchErrors", batchErrors);
    row.setProperty("failedCommits", failedCommits);
    row.setProperty("commitErrors", commitErrors);
    row.setProperty("wasTerminated", false);
    return Stream.of(row);
  }

  /** The sum of the single numeric column of every row the statement answers. */
  private static long numericResult(final Database database, final String statement, final Map<String, Object> params) {
    return consumeRows(database, statement, params, NAME, true);
  }

  /**
   * Runs the statement and consumes its rows: answers the sum of the single numeric column of every row when {@code numeric}, and 0 after dropping them otherwise.
   *
   * @param procedure the name a refusal is reported under
   */
  static long consumeRows(final Database database, final String statement, final Map<String, Object> params, final String procedure, final boolean numeric) {
    long sum = 0;
    try (final ResultSet rs = database.command("opencypher", statement, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        if (!numeric)
          continue;
        final List<String> names = List.copyOf(row.getPropertyNames());
        if (names.size() != 1)
          throw new CommandSemanticException(procedure + "(): the statement must answer a single column, got " + names);
        if (!(row.getProperty(names.getFirst()) instanceof Number number))
          throw new CommandSemanticException(procedure + "(): the statement must answer a number");
        sum += number.longValue();
      }
    }
    return sum;
  }
}
