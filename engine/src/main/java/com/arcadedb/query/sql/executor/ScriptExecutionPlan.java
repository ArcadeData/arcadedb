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
package com.arcadedb.query.sql.executor;

/**
 * Created by luigidellaquila on 08/08/16.
 */

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.async.AsyncQuiesce;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.parser.BreakStatement;
import com.arcadedb.query.sql.parser.DDLStatement;
import com.arcadedb.query.sql.parser.Limit;
import com.arcadedb.query.sql.parser.Statement;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.arcadedb.query.sql.executor.AbstractExecutionStep.DEFAULT_FETCH_RECORDS_PER_PULL;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class ScriptExecutionPlan implements InternalExecutionPlan {
  private final CommandContext        context;
  private       boolean               executed    = false;
  protected     List<ScriptLineStep>  steps       = new ArrayList<>();
  private       ExecutionStepInternal lastStep    = null;
  private       ResultSet             finalResult = null;
  private       List<Statement>       statements;
  private       String                statementAsString;

  public ScriptExecutionPlan(final CommandContext context) {
    this.context = context;
  }

  @Override
  public void reset(final CommandContext context) {
    // TODO
    throw new UnsupportedOperationException();
  }

  /**
   * The script lines are chained through {@code prev} by {@link #chain}, so releasing the tail of
   * {@link #steps} cascades over every line and the per-statement plan each one holds. {@code lastStep} is an
   * execution cursor, not an ownership handle: {@link #executeUntilReturn()} and {@link #doExecute} swap it
   * for a {@link ReturnStep} or a {@link BreakStep} that is not part of the chain, so closing it would
   * release nothing.
   * <p>
   * Nothing is closed through {@code lastStep} on purpose. On the normal path it is already the tail of
   * {@link #steps}; on the RETURN/BREAK paths it holds no resources of its own; and when it is the last step
   * of a nested plan, that plan is held by one of these script lines and is released by the walk below, so
   * closing it here would close the nested chain twice.
   * <p>
   * The walk in {@link ScriptLineStep#close()} is iterative, which keeps a large batch off the stack.
   */
  @Override
  public void close() {
    if (!steps.isEmpty())
      steps.getLast().close();
  }

  @Override
  public ResultSet fetchNext(final int n) {
    doExecute(n);

    if (lastStep instanceof BreakStep)
      return BreakStatement.BREAK_RESULTSET;

    return new ResultSet() {

      @Override
      public boolean hasNext() {
        final int totalFetched = 0;
        return finalResult.hasNext() && totalFetched < n;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();

        return finalResult.next();
      }

      @Override
      public void close() {
        finalResult.close();
      }

      @Override
      public Optional<ExecutionPlan> getExecutionPlan() {
        return finalResult == null ? Optional.empty() : finalResult.getExecutionPlan();
      }
    };
  }

  /**
   * Runs the whole script, once, inside a single schema recording session when every statement in it is batchable
   * schema definition DDL (issue #6990).
   * <p>
   * Each DDL statement opens a session of its own, and under HA the OUTERMOST session on the thread is the Raft entry
   * boundary - so {@code CREATE TYPE; CREATE PROPERTY; CREATE PROPERTY; CREATE INDEX} is four entries, four serialized
   * copies of the full schema and four synchronous quorum round trips, each taken with the database write lock held.
   * A script is neither a session nor a transaction, so nothing collapsed them. Opening one outer frame here makes
   * all four nest into it and publish once. On a non-replicated database the same frame collapses N schema-file
   * writes into one.
   * <p>
   * The batch is opted into, not assumed: {@link #batchableAsOneSchemaSession()} requires every statement to be a
   * {@link DDLStatement} that answers {@link DDLStatement#isBulkSchemaScopeSafe(DatabaseInternal)}, so a script that
   * mixes in DML, that contains a rebuild/refresh/truncate/compaction, or that indexes or repartitions a type which
   * already exists, keeps the pre-existing one-session-per-statement behaviour.
   * <p>
   * THE ASYNC WORKERS ARE QUIESCED BEFORE THE FRAME OPENS, NOT INSIDE IT. The frame is the database write lock, held
   * across the whole script, and a statement in it that builds an index ({@code CREATE INDEX}, a {@code CREATE TYPE}
   * with a super type or a unique constraint, a super type added by {@code ALTER TYPE}) waits for every worker to
   * commit its open batch. A worker's commit takes the read lock this thread's write lock excludes, so the wait never
   * ended, and every write behind the script queued on the lock for good. The statement run on its own already asks
   * outside its frame ({@code CreateTypeAbstractStatement}); the batch is one frame, so it asks once, here. A nested
   * quiescence on this thread rides on this one, and a database that never used async has nothing to park.
   */
  private void doExecute(final int n) {
    if (executed)
      return;

    if (batchableAsOneSchemaSession()) {
      final DatabaseInternal database = context.getDatabase();
      final long schemaChanges = DDLExecutionPlan.schemaChangesOf(database);
      try (final AsyncQuiesce asyncPaused = database.quiesceAsync()) {
        database.getSchema().bulkChange(() -> doExecuteInternal(n));
      } finally {
        // The schema is saved when the frame ends, so the statements inside it cannot tell (issue #14550)
        DDLExecutionPlan.reportSchemaChangeSince(database, schemaChanges);
      }
    } else
      doExecuteInternal(n);
  }

  /**
   * Whether this script is a batch of schema definition and nothing else, and may therefore run as one session.
   * <p>
   * A single-statement script is deliberately excluded: it already produces exactly one session, so wrapping it would
   * add a frame that changes nothing but the code path it takes.
   * <p>
   * Asked ONCE, before the first statement runs, so the statements whose answer depends on the schema
   * ({@code CREATE INDEX} on an existing type) see the schema the script started from. Re-asking per statement would
   * be worse than useless: the answer decides whether to open a frame around ALL of them, and by the time the second
   * statement runs that decision has already been taken.
   */
  private boolean batchableAsOneSchemaSession() {
    if (statements == null || statements.size() < 2)
      return false;

    final DatabaseInternal database = context.getDatabase();
    if (database == null
        || !database.getConfiguration().getValueAsBoolean(GlobalConfiguration.SCHEMA_BULK_DDL_SCRIPT))
      return false;

    for (final Statement statement : statements)
      if (!(statement instanceof DDLStatement ddl) || !ddl.isBulkSchemaScopeSafe(database))
        return false;

    return true;
  }

  private void releaseScriptVariables() {
    // The script that opened the query gives back what the variables of all its blocks hold
    if (context.getParent() == null && QueryHeapBudget.isEnabled())
      context.getQueryHeapTracker().releaseVariables();
  }

  private void doExecuteInternal(final int n) {
    try {
      runScript(n);
    } finally {
      releaseScriptVariables();
    }
  }

  private void runScript(final int n) {
    if (!executed) {
      executeUntilReturn();
      executed = true;
      finalResult = new InternalResultSet();
      if (lastStep != null) {
        ResultSet partial = lastStep.syncPull(context, n);

        if (partial == BreakStatement.BREAK_RESULTSET) {
          lastStep = new BreakStep(context);
          return;
        }

        while (partial.hasNext()) {
          while (partial.hasNext()) {
            ((InternalResultSet) finalResult).add(partial.next());
          }
          partial = lastStep.syncPull(context, n);
        }

        if (lastStep instanceof ScriptLineStep step) {
          ((InternalResultSet) finalResult).setPlan(step.plan());
          // the rows are drained, so a SELECT ... FACETS on the last line has its facets computed: they are the script's
          ((InternalResultSet) finalResult).setFacets(step.plan().getFacets());
        }
      }
    }
  }

  /** The facets of the last statement when it is a {@code SELECT ... FACETS}, null for any other script or before execution. */
  @Override
  public FacetResults getFacets() {
    return finalResult == null ? null : finalResult.getFacets();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    for (int i = 0; i < steps.size(); i++) {
      final ExecutionStepInternal step = steps.get(i);
      result.append(step.prettyPrint(depth, indent));
      if (i < steps.size() - 1)
        result.append("\n");
    }
    return result.toString();
  }

  public void chain(final InternalExecutionPlan nextPlan) {
    chain(new ScriptLineStep(nextPlan, context));
  }

  /**
   * Chains a line planned when the script reaches it (issue #14779): planned up front, a statement missed what the statements
   * before it changed in the schema, a type or a bucket they created or an index they dropped.
   */
  public void chain(final Statement statement) {
    chain(statement, false, 0);
  }

  /**
   * @param noCache plans the statement without the execution plan cache
   * @param rowCap  the rows the caller reads at most from this line, {@code 0} for none
   */
  public void chain(final Statement statement, final boolean noCache, final int rowCap) {
    chain(new ScriptLineStep(statement, noCache, rowCap, context));
  }

  private void chain(final ScriptLineStep nextStep) {
    final ScriptLineStep lastStep = steps.isEmpty() ? null : steps.getLast();
    if (lastStep != null)
      nextStep.setPrevious(lastStep);

    steps.add(nextStep);
    this.lastStep = nextStep;
  }

  @Override
  public List<ExecutionStep> getSteps() {
    // TODO do a copy of the steps
    return (List) steps;
  }

  public void setSteps(final List<ExecutionStepInternal> steps) {
    this.steps = (List) steps;
  }

  @Override
  public Result toResult() {
    final ResultInternal result = new ResultInternal(context.getDatabase());
    result.setProperty("type", "ScriptExecutionPlan");
    result.setProperty("javaType", getClass().getName());
    result.setProperty("cost", getCost());
    result.setProperty("prettyPrint", prettyPrint(0, 2));
    result.setProperty("steps", steps == null ? null : steps.stream().map(x -> x.toResult()).collect(Collectors.toList()));
    return result;
  }

  @Override
  public boolean canBeCached() {
    return false;
  }

  public boolean containsReturn() {
    for (final ExecutionStepInternal step : steps) {
      if (step instanceof ReturnStep)
        return true;

      // any line, not the first one: answering for the first line alone hid a RETURN written after it
      if (step instanceof ScriptLineStep lineStep && lineStep.containsReturn())
        return true;
    }

    return false;
  }

  /**
   * executes all the script and returns last statement execution step, so that it can be executed
   * from outside
   *
   * @return
   */
  public ExecutionStepInternal executeUntilReturn() {
    if (!steps.isEmpty()) {
      lastStep = steps.getLast();
      for (int i = 0; i < steps.size() - 1; i++) {
        final ScriptLineStep step = steps.get(i);
        if (step.containsReturn()) {
          final ExecutionStepInternal returnStep = step.executeUntilReturn(context);
          if (returnStep != null) {
            lastStep = returnStep;
            return lastStep;
          }
        }
        if (drainLine(step) == BreakStatement.BREAK_RESULTSET) {
          lastStep = new BreakStep(context);
          return lastStep;
        }
      }
      this.lastStep = steps.getLast();
    }
    return lastStep;
  }

  /**
   * executes the whole script and returns last statement ONLY if it's a RETURN, otherwise it
   * returns null;
   *
   * @return
   */
  public ExecutionStepInternal executeFull() {
    for (final ScriptLineStep step : steps) {
      if (step.containsReturn()) {
        final ExecutionStepInternal returnStep = step.executeUntilReturn(context);
        if (returnStep != null)
          return returnStep;
      }

      if (drainLine(step) == BreakStatement.BREAK_RESULTSET)
        return new BreakStep(context);
    }

    return null;
  }

  /**
   * Runs one script line to exhaustion, leaving the command deadline as it found it.
   * <p>
   * Every line of a script is planned against the <em>same</em> context, so a line carrying a {@code TIMEOUT}
   * clause pins its instant exactly where the lines after it will read it - and those have no
   * {@link TimeoutStep} of their own to catch anything, so they abort on a bound that belonged to a statement
   * that had already finished. {@code SELECT ... TIMEOUT 50; <anything slower than 50ms>;} failed on its second
   * line for that reason. Restoring here scopes a clause to the statement that wrote it (issue #6304).
   * <p>
   * What the snapshot holds when no clause pinned anything is the command's own
   * {@code arcadedb.command.timeout} instant, so restoring it keeps that bound in force across the whole script
   * - which is right, because the script is one command.
   * <p>
   * The last line is drained by {@link #doExecute} rather than here, and deliberately keeps its pin: there is no
   * statement after it to poison, and the context dies with the script.
   *
   * @return {@link BreakStatement#BREAK_RESULTSET} if the line broke out of an enclosing loop, otherwise
   * {@code null}
   */
  private ResultSet drainLine(final ScriptLineStep step) {
    // A script of many short statements never spends long inside any one of them, so no guard in a loop would see a
    // termination: each line checks it before it starts (issue #9680)
    final RunningQuery runningQuery = context.getRunningQuery();
    if (runningQuery != null)
      runningQuery.checkNotTerminated("the script");

    final long deadline = context.getCommandDeadline();
    final String deadlineDescription = context.getCommandDeadlineDescription();
    final boolean deadlinePartial = context.isCommandDeadlinePartial();
    try {
      ResultSet lastResult = step.syncPull(context, DEFAULT_FETCH_RECORDS_PER_PULL);

      if (lastResult == BreakStatement.BREAK_RESULTSET)
        return lastResult;

      while (lastResult.hasNext()) {
        while (lastResult.hasNext())
          lastResult.next();

        lastResult = step.syncPull(context, DEFAULT_FETCH_RECORDS_PER_PULL);
      }
      // The line is not the answer of the script and was read to the end: the rows an UPDATE holds give their heap back, so
      // the iterations of a loop do not add up
      if (step.plan instanceof UpdateExecutionPlan update)
        update.discardAnswer();
      return null;
    } finally {
      context.setCommandDeadline(deadline, deadlineDescription, deadlinePartial);
    }
  }

  @Override
  public String getStatement() {
    if (statementAsString == null)
      statementAsString = statements.stream().map(Statement::toString).collect(Collectors.joining(";"));
    return statementAsString;
  }

  @Override
  public void setStatements(final List<Statement> statements) {
    this.statements = statements;
  }

  @Override
  public int getLimit() {
    if (statements.size() == 1) {
      final Limit l = statements.getFirst().getLimit();
      return l != null ? l.getValue(context) : 0;
    }
    return InternalExecutionPlan.super.getLimit();
  }
}
