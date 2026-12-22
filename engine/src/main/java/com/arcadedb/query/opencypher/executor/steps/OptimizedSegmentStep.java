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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.executor.operators.EdgeTypeScan;
import com.arcadedb.query.opencypher.executor.operators.InputRows;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelScan;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * The step that runs the optimizer's plan of a run of consecutive MATCH clauses of a statement, in the place of the steps of those
 * clauses (#15769). The rows of the step before it are the input of the plan: they reach its {@link InputRows} leaf through the
 * context of the execution, since the plan is cached and shared by every execution of the statement. A run that is the first clause
 * of the statement has no step before it, and its plan no such leaf.
 * <p>
 * Each pull is a run of the plan over what the step before it answers to that pull, as the steps of the clauses it replaces do: the
 * chain a RETURN DISTINCT runs once per row pulls it again for every row. The plan is executed when the first row is asked for.
 * <p>
 * In a statement that writes, a run that has no more rows reads what its operators left of the input, and drops it: a join whose
 * other side is empty stops before the end of its input, and a WHERE that is always false never starts it. The steps read it all, so
 * an error of an input row refuses the statement, rather than being lost while the clauses after this one write (#15799). A consumer
 * that stops before the last row of the run reads no more.
 * <p>
 * The run that starts the statement, whose plan is a scan of a label or of relationship types, can also hand its rows to the
 * aggregation of the WITH after it in the workers of a parallel scan, as the MATCH of a statement of one run does (issue #8797).
 */
public class OptimizedSegmentStep extends AbstractExecutionStep implements ParallelRowSource {
  private final PhysicalPlan plan;
  private final int          segment;
  private final boolean      readsInputToTheEnd;
  // The runs handed out and not closed yet, which a consumer may leave open: close() closes them, with the operators' cursors
  // (issue #7010). Not a latch: a step after this one may close the chain at the end of one run of a RETURN DISTINCT's chain, and
  // the next run pulls this step again, as it pulls the steps this one replaces
  private final List<Run>    openRuns = new ArrayList<>(1);

  /**
   * @param plan    the plan of the run of MATCH clauses
   * @param segment the position of the run's first MATCH clause in the statement, which keys the input rows of its plan
   * @param writes  whether the statement writes: the input is then read to its end, whatever the operators skip
   */
  public OptimizedSegmentStep(final PhysicalPlan plan, final int segment, final boolean writes, final CommandContext context) {
    super(context);
    this.plan = plan;
    this.segment = segment;
    this.readsInputToTheEnd = writes;
  }

  @Override
  public ResultSet syncPull(final CommandContext ctx, final int nRecords) throws TimeoutException {
    final Run run = new Run(ctx, nRecords);
    openRuns.add(run);
    return run;
  }

  @Override
  public void close() {
    // From the last: a run removes itself from the list as it closes
    for (int i = openRuns.size() - 1; i >= 0; i--)
      openRuns.get(i).close();
    super.close();
  }

  @Override
  public String parallelVariable() {
    if (prev != null)
      return null;
    final PhysicalOperator root = plan.getRootOperator();
    if (root instanceof NodeByLabelScan scan)
      return scan.getVariable();
    return root instanceof EdgeTypeScan scan ? scan.parallelVariable() : null;
  }

  @Override
  public ParallelRecordScan planParallelRows(final CommandContext ctx, final List<BooleanExpression> filters) {
    // Only before a run started: a started scan cannot be taken over
    if (prev != null || !openRuns.isEmpty())
      return null;
    final PhysicalOperator root = plan.getRootOperator();
    if (root instanceof NodeByLabelScan scan)
      return scan.planParallelRows(ctx, filters);
    return root instanceof EdgeTypeScan scan ? scan.newStep(ctx).planParallelRows(ctx, filters) : null;
  }

  public PhysicalPlan getPlan() {
    return plan;
  }

  public int getSegment() {
    return segment;
  }

  @Override
  public String getName() {
    return "OptimizedSegmentStep";
  }

  @Override
  public String getType() {
    return getName();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    final String spaces = "  ".repeat(Math.max(0, depth * indent));
    result.append(spaces).append("+ OPTIMIZED MATCH (physical operators, clause ").append(segment).append(")");
    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(", rows=").append(rowCount).append(")");
    result.append('\n');
    for (final String line : plan.explain().split("\n"))
      result.append(spaces).append("  ").append(line).append('\n');
    return result.toString();
  }

  /** One run of the plan: started at the first row asked for, so a consumer that asks for none reads nothing. */
  private final class Run implements ResultSet {
    private final CommandContext ctx;
    private final int            nRecords;
    private       InputOfARun    input;
    private       ResultSet      rows;
    private       boolean        ended;

    private Run(final CommandContext ctx, final int nRecords) {
      this.ctx = ctx;
      this.nRecords = nRecords;
    }

    @Override
    public boolean hasNext() {
      if (ended)
        return false;
      final long begin = ctx.isProfiling() ? System.nanoTime() : 0;
      try {
        if (rows == null)
          start();
        if (rows.hasNext())
          return true;
        if (input != null && readsInputToTheEnd)
          input.readToTheEnd(ctx);
        return false;
      } finally {
        if (ctx.isProfiling()) {
          if (cost < 0)
            cost = 0;
          cost += System.nanoTime() - begin;
        }
      }
    }

    private void start() {
      if (prev != null) {
        input = new InputOfARun(prev.syncPull(ctx, nRecords), readsInputToTheEnd);
        InputRows.feed(ctx, segment, input);
      }
      rows = plan.getRootOperator().execute(ctx, nRecords);
    }

    @Override
    public Result next() {
      if (!hasNext())
        throw new NoSuchElementException();
      if (ctx.isProfiling())
        rowCount++;
      return rows.next();
    }

    @Override
    public void close() {
      if (ended)
        return;
      ended = true;
      openRuns.remove(this);
      try {
        if (rows != null)
          rows.close();
      } finally {
        if (input != null) {
          input.end();
          InputRows.release(ctx, segment);
        }
      }
    }
  }

  /**
   * The rows of the step before, closed once whether the plan or the run closes them first. Where the run reads them to the end, the
   * plan does not close them: a join closes its input as soon as it knows it has no more rows.
   */
  private static final class InputOfARun implements ResultSet {
    private final ResultSet rows;
    private final boolean   closedByTheRunAlone;
    private       boolean   closed;

    private InputOfARun(final ResultSet rows, final boolean closedByTheRunAlone) {
      this.rows = rows;
      this.closedByTheRunAlone = closedByTheRunAlone;
    }

    /** Reads the rows the plan left, holding none, and closes. */
    private void readToTheEnd(final CommandContext ctx) {
      if (closed)
        return;
      final WorkGuard guard = WorkGuard.forCommandDeadline(ctx);
      while (rows.hasNext()) {
        guard.check();
        rows.next();
      }
      end();
    }

    @Override
    public boolean hasNext() {
      return !closed && rows.hasNext();
    }

    @Override
    public Result next() {
      if (closed)
        throw new NoSuchElementException();
      return rows.next();
    }

    @Override
    public void close() {
      if (!closedByTheRunAlone)
        end();
    }

    private void end() {
      if (!closed) {
        closed = true;
        rows.close();
      }
    }
  }
}
