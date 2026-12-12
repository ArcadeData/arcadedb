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

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.BreakStatement;
import com.arcadedb.query.sql.parser.LetStatement;
import com.arcadedb.query.sql.parser.ReturnStatement;
import com.arcadedb.query.sql.parser.Statement;

import java.util.NoSuchElementException;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 * <p>
 * This step represents the execution plan of an instruction instide a batch script
 */
public class ScriptLineStep extends AbstractExecutionStep {
  // Null until the script reaches the line when it is built from its statement, see plan(). Assigned only by the thread that runs
  // the script, as every other state of a script line
  protected     InternalExecutionPlan plan;
  private final Statement             statement;
  private final boolean               noCache;
  private final int                   rowCap;

  boolean executed = false;

  public ScriptLineStep(final InternalExecutionPlan nextPlan, final CommandContext context) {
    super(context);
    this.plan = nextPlan;
    this.statement = null;
    this.noCache = false;
    this.rowCap = 0;
  }

  /**
   * A line planned when the script reaches it, not when the script is built (issue #14779): the statements before it have run by
   * then, so its plan sees the types, buckets and indexes they created or dropped, as the same statement sent on its own does.
   *
   * @param noCache plans without the execution plan cache
   * @param rowCap  the rows the caller reads at most from this line, {@code 0} for none (see {@link InternalExecutionPlan#applyRowCap})
   */
  public ScriptLineStep(final Statement statement, final boolean noCache, final int rowCap, final CommandContext context) {
    super(context);
    this.statement = statement;
    this.noCache = noCache;
    this.rowCap = rowCap;
  }

  /** The plan of the line, made on the first call when the line was built from its statement. */
  InternalExecutionPlan plan() {
    if (plan == null && statement != null) {
      plan = noCache ? statement.createExecutionPlanNoCache(context) : statement.createExecutionPlan(context);
      if (rowCap > 0)
        plan.applyRowCap(rowCap);
      // The statements planned after a LET read its variables as script variables: every variable it assigns, not only the
      // first one, so `LET $a = 1, $b = 2` declares both (issue #14045)
      if (statement instanceof LetStatement let)
        for (final String varName : let.getVariableNames())
          context.declareScriptVariable(varName);
    }
    return plan;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final InternalExecutionPlan plan = plan();
    if (!executed) {
      if (plan instanceof InsertExecutionPlan executionPlan)
        executionPlan.executeInternal();
      else if (plan instanceof DeleteExecutionPlan executionPlan)
        executionPlan.executeInternal();
      else if (plan instanceof UpdateExecutionPlan executionPlan)
        executionPlan.executeInternal();
      else if (plan instanceof DDLExecutionPlan executionPlan)
        executionPlan.executeInternal();
      else if (plan instanceof SingleOpExecutionPlan executionPlan) {
        final ResultSet res = executionPlan.executeInternal();
        if (res == BreakStatement.BREAK_RESULTSET)
          return res;
      }

      executed = true;
    }
    return plan.fetchNext(nRecords);
  }

  public boolean containsReturn() {
    // Not planned yet: the statement answers without the plan, which the line must not make before the script reaches it
    if (plan == null && statement != null)
      return statement.containsReturn();

    if (plan instanceof ScriptExecutionPlan executionPlan)
      return executionPlan.containsReturn();

    else if (plan instanceof SingleOpExecutionPlan executionPlan) {
      return executionPlan.statement instanceof ReturnStatement;

    } else if (plan instanceof IfExecutionPlan) {
      // both branches: the one that runs is known only when the condition is evaluated, and the statements hold the answer
      // whether or not the branch has been planned yet
      final IfStep step = (IfStep) plan.getSteps().getFirst();
      return Statement.anyContainsReturn(step.positiveStatements) || Statement.anyContainsReturn(step.negativeStatements);
    } else if (plan instanceof ForEachExecutionPlan executionPlan)
      return executionPlan.containsReturn();

    return false;
  }

  /**
   * A batch script chains one step per statement, so the chain is as long as the script. The
   * cascade in {@link AbstractExecutionStep#close()} is recursive, which overflows the stack on
   * large imports, hence the chain of script lines is walked iteratively here. A plan that fails to
   * close does not stop the walk: the first failure is rethrown once every line has been released.
   * An {@link Error} is deliberately not caught and does abort the walk, unlike the previous
   * try/finally: once the JVM reports one there is no value in releasing the remaining plans.
   */
  @Override
  public void close() {
    RuntimeException error = null;
    ExecutionStepInternal current = this;

    while (current instanceof ScriptLineStep step) {
      try {
        if (step.plan != null)
          step.plan.close();
      } catch (final RuntimeException e) {
        if (error == null)
          error = e;
      }
      current = step.prev;
    }

    // Defensive, and unreachable today: chain() is the only place a script line gets a previous step
    // and it always passes another script line, so the walk above ends on null. Should the chain ever
    // end on a step of another kind, that tail is bounded and can cascade the usual way.
    if (current != null) {
      try {
        current.close();
      } catch (final RuntimeException e) {
        if (error == null)
          error = e;
      }
    }

    if (error != null)
      throw error;
  }

  public ExecutionStepInternal executeUntilReturn(final CommandContext context) {
    final InternalExecutionPlan plan = plan();
    if (plan instanceof ScriptExecutionPlan executionPlan)
      return executionPlan.executeUntilReturn();
    else if (plan instanceof SingleOpExecutionPlan executionPlan) {
      if (executionPlan.statement instanceof ReturnStatement)
        return new ReturnStep(executionPlan.statement, context);
    } else if (plan instanceof IfExecutionPlan executionPlan)
      // the whole taken branch runs; a non-null answer is a RETURN or BREAK that ran in it, never its last statement unexecuted
      return executionPlan.executeFull();
    else if (plan instanceof ForEachExecutionPlan executionPlan) {
      // A FOREACH or WHILE with a RETURN in its body: run the loop now. If it stopped on that RETURN this line is the script's
      // answer, read back the way the loop's rows are read when it is the last line; otherwise the script goes on (#11892)
      if (!executed) {
        executionPlan.executeInternal();
        executed = true;
      }
      return executionPlan.executedReturn() ? this : null;
    } else if (plan instanceof BreakStatement)
      return new BreakStep(context);

    throw new NoSuchElementException();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    if (plan == null)
      return "Script Line";
    return plan.prettyPrint(depth, indent);
  }
}
