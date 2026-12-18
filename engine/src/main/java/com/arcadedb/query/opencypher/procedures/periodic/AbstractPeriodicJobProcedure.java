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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher.procedures.periodic;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.control.DoWhen;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Stream;

/**
 * What {@code apoc.periodic.submit}, {@code repeat} and {@code countdown} (issue #14009) share: the name and the statement given as text, the declaration of what that
 * statement runs (as {@code apoc.do.when} declares its branches), the refusal of a statement that changes the schema or the security (APOC refuses them too), and the start
 * of the job as the user of the call.
 */
abstract class AbstractPeriodicJobProcedure implements CypherProcedure {
  /** The index of the argument that holds the statement. */
  private static final int STATEMENT = 1;

  @Override
  public List<String> getYieldFields() {
    return List.of("name", "delay", "rate", "done", "cancelled");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  /** The statement runs with the privileges of the caller: a call declares what the statement it is given can run. */
  @Override
  public void collectWriteOperations(final List<Expression> arguments, final Set<OperationType> operations) {
    if (arguments.size() <= STATEMENT)
      return;
    DoWhen.collectBranchOperations(arguments.get(STATEMENT), operations);
  }

  /**
   * Validates the arguments, then starts the job.
   *
   * @param mode            what a run does with the rows of the statement
   * @param params          the parameters of the statement
   * @param delay           the delay of the first run, in seconds
   * @param rate            the rate to report, in seconds
   * @param intervalSeconds the wait between two runs, or 0 for a job that runs once
   */
  protected Stream<Result> start(final Object[] args, final CommandContext context, final PeriodicJobs.Mode mode, final Map<String, Object> params, final long delay,
      final long rate, final long intervalSeconds) {
    final String name = requireText(args[0], "name");
    final String statement = requireText(args[STATEMENT], "statement");
    final Database database = context.getDatabase();
    refuseWhatCannotRunInTheBackground(database, statement);

    final DatabaseInternal internal = (DatabaseInternal) database;
    // bound HERE, on the thread of the call: the job runs as the user that submitted it
    final Callable<Boolean> run = CallerUser.bind(internal, PeriodicJobs.statementRun(database, statement, params, mode, getName())::run);
    final PeriodicJobs.Job job = PeriodicJobs.start(internal, name, delay, rate, intervalSeconds, run::call);
    return Stream.of(job.toResult());
  }

  /** The params of the statement, from the {@code params} entry of the config map. */
  protected Map<String, Object> paramsOf(final Object[] args, final int index) {
    final Map<String, Object> config = optionalMapArgOrRefuse(args, index, "config");
    final Object params = config.get("params");
    if (params == null)
      return Collections.emptyMap();
    if (!(params instanceof Map<?, ?> map))
      throw new CommandSemanticException(getName() + "(): params must be a map, got " + params.getClass().getSimpleName());
    return Map.copyOf(castMap(map));
  }

  /** A rate or a delay, in whole seconds, not below the minimum of the server. */
  protected long seconds(final Object value, final String what) {
    if (!(value instanceof Number number) || number.doubleValue() != number.longValue())
      throw new CommandSemanticException(getName() + "(): the " + what + " must be a whole number of seconds, got " + value);
    final long seconds = number.longValue();
    if (seconds < PeriodicJobs.minRateSeconds() || seconds < 0)
      throw new CommandSemanticException(getName() + "(): the " + what + " must be at least " + PeriodicJobs.minRateSeconds() + " seconds ("
          + GlobalConfiguration.OPENCYPHER_PERIODIC_MIN_RATE_SECONDS.getKey() + "), got " + seconds);
    return seconds;
  }

  private String requireText(final Object value, final String what) {
    if (!(value instanceof String text) || text.isBlank())
      throw new CommandSemanticException(getName() + "(): the " + what + " must be a non-empty string, got " + (value == null ? "null" : value));
    return text;
  }

  /** As APOC, a statement that changes the schema or the security is not a job; and a statement that does not parse is refused at the call, not in the background. */
  private void refuseWhatCannotRunInTheBackground(final Database database, final String statement) {
    final QueryEngine.AnalyzedQuery analyzed;
    try {
      analyzed = database.getQueryEngine("opencypher").analyze(statement);
    } catch (final RuntimeException e) {
      throw new CommandSemanticException(getName() + "(): the statement does not parse: " + e.getMessage());
    }
    final Set<OperationType> operations = analyzed.getOperationTypes();
    if (analyzed.isDDL() || operations.contains(OperationType.SCHEMA) || operations.contains(OperationType.ADMIN))
      throw new CommandSemanticException(
          getName() + "(): the statement of a background job cannot change the schema or the security (" + operations + "): run it as a statement of its own");
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> castMap(final Map<?, ?> map) {
    return (Map<String, Object>) map;
  }
}
