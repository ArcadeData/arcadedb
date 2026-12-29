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
import com.arcadedb.query.opencypher.executor.operators.InputRows;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * The step that runs the optimizer's plan of an {@code OPTIONAL MATCH} (#15593): the rows of the plan, and for each input row the plan
 * has none for, that row with null for the names the clause binds.
 * <p>
 * The plan runs over many input rows at once, not once per row. Each row it is given carries its place in the input under
 * {@link InputRows#ROW_NUMBER}, which every row made of it still holds: the operators of a run of MATCH clauses keep the names of the
 * input row, and hand their rows out in the order of the input. A place the plan passes over is an input row with no match.
 * <p>
 * The input is given in parts of up to {@link #MAX_PART} rows, the plan running again for each. What the plan has no match for is only
 * known once it hands out a later row or ends, so without the parts a clause that never matches would hold its whole input.
 * <p>
 * In a statement that cannot write, the matches of a row are remembered for the rows that follow it with the same values for what the
 * clause reads, as {@link OptionalMatchStep} does (#11083): the rows an expansion made of one node come one after the other. Where no
 * row repeats the one before it, remembering stops until one does.
 */
public class OptimizedOptionalStep extends AbstractExecutionStep {
  private static final int FIRST_PART             = 16;
  /** Bounds the input rows held at once. Also below the 8,192 sources from which a walk over an analytical view runs in parallel, out of order. */
  static final         int MAX_PART               = 4096;
  /** Past this many matches of one input row nothing is remembered: the memory of the memo stays bounded. */
  private static final int MAX_REMEMBERED_MATCHES = 10_000;
  /** Rows matched since one repeated the row before it, past which nothing is remembered until the next that does. */
  private static final int MEMO_PROBATION         = 64;

  private final PhysicalPlan plan;
  private final int          segment;
  private final String[]     names;
  private final String[]     memoKey;
  // The runs handed out and not closed yet, see OptimizedSegmentStep
  private final List<Run>    openRuns = new ArrayList<>(1);
  // The rows matched since one last repeated the row before it. Over all the runs: a subquery body runs the clause again for each outer
  // row, mostly over one input row
  private       int          withoutRepeat;
  // Told by PROFILE
  private       long         planRuns;
  private       long         matched;
  private       long         reused;

  /**
   * @param plan    the plan of the clause
   * @param segment the position of the clause in the statement, which keys the input rows of its plan
   * @param names   the names the clause binds, null on a row with no match unless the input row holds them
   * @param memoKey the names of the input row the matches are a function of, null when they are not to be remembered
   */
  public OptimizedOptionalStep(final PhysicalPlan plan, final int segment, final Collection<String> names,
      final Collection<String> memoKey, final CommandContext context) {
    super(context);
    this.plan = plan;
    this.segment = segment;
    this.names = names.toArray(new String[0]);
    this.memoKey = memoKey != null ? memoKey.toArray(new String[0]) : null;
  }

  @Override
  public ResultSet syncPull(final CommandContext ctx, final int nRecords) throws TimeoutException {
    final Run run = prev != null ? new RunOverInput(ctx, nRecords) : new Run(ctx, nRecords);
    openRuns.add(run);
    return run;
  }

  @Override
  public void close() {
    for (int i = openRuns.size() - 1; i >= 0; i--)
      openRuns.get(i).close();
    super.close();
  }

  public PhysicalPlan getPlan() {
    return plan;
  }

  @Override
  public String getName() {
    return "OptimizedOptionalStep";
  }

  @Override
  public String getType() {
    return getName();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    final String spaces = "  ".repeat(Math.max(0, depth * indent));
    result.append(spaces).append("+ OPTIMIZED OPTIONAL MATCH (physical operators, clause ").append(segment).append(")");
    if (memoKey != null && prev != null)
      result.append(" [matches reused per ").append(memoKey.length == 0 ? "query" : String.join(", ", memoKey)).append("]");
    if (context.isProfiling()) {
      result.append(" (").append(getCostFormatted()).append(", rows=").append(rowCount).append(", plan runs: ").append(planRuns).append(")");
      if (memoKey != null && prev != null)
        result.append(" match runs: ").append(matched).append(", reused: ").append(reused);
    }
    result.append('\n');
    for (final String line : plan.explain().split("\n"))
      result.append(spaces).append("  ").append(line).append('\n');
    return result.toString();
  }

  /** The input row with null for every name the clause binds and the row does not hold. */
  private ResultInternal withoutMatch(final Result input) {
    final ResultInternal row = input != null ? ResultInternal.copyBindings(input, names.length) : new ResultInternal();
    for (final String name : names)
      if (input == null || !input.listsProperty(name))
        row.setProperty(name, null);
    return row;
  }

  /** The row without its number. */
  private static Result withoutNumber(final Result row) {
    if (row instanceof ResultInternal numbered) {
      numbered.dropBinding(InputRows.ROW_NUMBER);
      return numbered;
    }
    final ResultInternal copy = new ResultInternal();
    for (final String name : row.getPropertyNames())
      if (!InputRows.ROW_NUMBER.equals(name))
        copy.setProperty(name, row.getProperty(name));
    return copy;
  }

  /** One run of the clause that opens the statement: the rows of the plan, or one row of nulls when it has none. */
  private class Run implements ResultSet {
    protected final CommandContext ctx;
    protected final int            nRecords;
    protected       ResultSet      rows;
    private         Result         next;
    private         boolean        started;
    private         boolean        ended;

    private Run(final CommandContext ctx, final int nRecords) {
      this.ctx = ctx;
      this.nRecords = nRecords;
    }

    @Override
    public final boolean hasNext() {
      if (next != null)
        return true;
      if (ended)
        return false;
      final long begin = ctx.isProfiling() ? System.nanoTime() : 0;
      try {
        next = fetch();
        if (next == null)
          close();
      } finally {
        if (ctx.isProfiling()) {
          if (cost < 0)
            cost = 0;
          cost += System.nanoTime() - begin;
        }
      }
      return next != null;
    }

    @Override
    public final Result next() {
      if (!hasNext())
        throw new NoSuchElementException();
      if (ctx.isProfiling())
        rowCount++;
      final Result row = next;
      next = null;
      return row;
    }

    /** The next row, null when there is none. */
    protected Result fetch() {
      final boolean first = !started;
      if (first) {
        started = true;
        startPlan();
      }
      if (rows.hasNext())
        return rows.next();
      return first ? withoutMatch(null) : null;
    }

    protected final void startPlan() {
      planRuns++;
      rows = plan.getRootOperator().execute(ctx, nRecords);
    }

    protected void closeInput() {
      // No input
    }

    @Override
    public final void close() {
      if (ended)
        return;
      ended = true;
      next = null;
      openRuns.remove(this);
      try {
        if (rows != null)
          rows.close();
      } finally {
        closeInput();
      }
    }
  }

  /**
   * One run over the rows of the step before. The rows of the part the plan is running over are held in the order of the input, from
   * {@code head}, the first one not answered in full, on.
   */
  private final class RunOverInput extends Run {
    private final WorkGuard guard;
    private final Part      part = new Part();
    private ResultSet       input;
    private boolean         inputEnded;
    // The rows of the part, and whether each one is answered with the matches of the row before it
    private Result[]        held    = new Result[4];
    private boolean[]       repeats = new boolean[4];
    // Whether its matches are remembered for the rows after it
    private boolean[]       recorded = new boolean[4];
    private int             count;
    private int             head;
    private int             limit;
    // A row of the plan not handed out yet, and the row of the part it is made of
    private Result          match;
    private int             matchOf;
    private boolean         headMatched;
    private boolean         planEnded = true;
    // Rows of a part given up, to be read again before the input
    private Result[]        again;
    private int             againIndex;
    // The key of the last row read that is no repeat
    private boolean         memo = memoKey != null;
    private Object[]        key;
    // Whether its matches are remembered
    private boolean         keyRecorded;
    // What each match of the row at the head, or of the last one before it that is no repeat, adds to it. Null when not remembered
    private List<ResultInternal> matches;
    // The next of them to hand out for the repeat at the head, -1 when none is being answered
    private int             replay = -1;

    private RunOverInput(final CommandContext ctx, final int nRecords) {
      super(ctx, nRecords);
      this.guard = WorkGuard.forCommandDeadline(ctx);
    }

    @Override
    protected Result fetch() {
      if (input == null)
        input = prev.syncPull(ctx, nRecords);
      while (true) {
        guard.check();
        if (replay >= 0) {
          if (replay < matches.size())
            return OptionalMatchStep.withMatch(held[head], matches.get(replay++));
          replay = -1;
          release();
          continue;
        }

        if (match == null && !planEnded)
          readMatch();
        if (match != null && matchOf == head) {
          final Result row = withoutNumber(match);
          match = null;
          if (recorded[head])
            remember(row);
          headMatched = true;
          return row;
        }

        // The plan is past the row at the head: it has no more matches
        if (head < count) {
          if (!repeats[head]) {
            final boolean matched = headMatched;
            if (recorded[head] && !matched)
              matches = new ArrayList<>(0);
            final Result row = held[head];
            release();
            if (!matched)
              return withoutMatch(row);
          } else if (matches == null)
            giveUpThePart();
          else {
            reused++;
            if (!matches.isEmpty())
              replay = 0;
            else {
              final Result row = held[head];
              release();
              return withoutMatch(row);
            }
          }
          continue;
        }

        // Every row held is answered, and the plan is done: what it left unread of the part has no match, and then comes the next part
        if (part.advance())
          continue;
        if (inputEnded && again == null)
          return null;
        startPart();
      }
    }

    private void startPart() {
      if (rows != null)
        rows.close();
      limit = limit == 0 ? FIRST_PART : Math.min(limit * 4, MAX_PART);
      count = 0;
      head = 0;
      part.waiting = false;
      planEnded = false;
      InputRows.feed(ctx, segment, part);
      // The clauses before write as their rows are read, and a join may open its other side first (#15593)
      part.hasNext();
      startPlan();
    }

    private void readMatch() {
      if (!rows.hasNext()) {
        planEnded = true;
        return;
      }
      match = rows.next();
      if (!(match.getProperty(InputRows.ROW_NUMBER) instanceof Integer number))
        throw new IllegalStateException("A row of the plan of the OPTIONAL MATCH at clause " + segment + " lost its input row");
      matchOf = number;
      if (matchOf < head || matchOf >= count)
        throw new IllegalStateException(
            "The plan of the OPTIONAL MATCH at clause " + segment + " does not keep the order of its input: row " + matchOf + " after row " + head);
    }

    /** Lets the row at the head go: it is answered in full. */
    private void release() {
      held[head++] = null;
      headMatched = false;
    }

    private void remember(final Result row) {
      if (!headMatched)
        matches = new ArrayList<>();
      else if (matches == null)
        return;
      if (matches.size() < MAX_REMEMBERED_MATCHES)
        matches.add(OptionalMatchStep.addedBy(held[head], row));
      else {
        memo = false;
        matches = null;
      }
    }

    /**
     * The rows from the head on wait for matches that were too many to remember: they are read again, each one given to the plan. What
     * the plan already made of the ones after them is made again.
     */
    private void giveUpThePart() {
      final int waiting = count - head;
      final int unread = again != null ? again.length - againIndex : 0;
      final Result[] rowsAgain = new Result[waiting + unread];
      System.arraycopy(held, head, rowsAgain, 0, waiting);
      if (unread > 0)
        System.arraycopy(again, againIndex, rowsAgain, waiting, unread);
      again = rowsAgain;
      againIndex = 0;
      key = null;
      match = null;
      planEnded = true;
      Arrays.fill(held, 0, count, null);
      count = 0;
      head = 0;
      limit = 0;
    }

    /** The next row of the input, whoever held it. */
    private Result read() {
      if (again != null) {
        final Result row = again[againIndex++];
        if (againIndex == again.length)
          again = null;
        return row;
      }
      if (inputEnded)
        return null;
      if (input.hasNext())
        return input.next();
      inputEnded = true;
      return null;
    }

    private void hold(final Result row, final boolean repeat, final boolean record) {
      if (count == held.length) {
        held = Arrays.copyOf(held, count * 2);
        repeats = Arrays.copyOf(repeats, count * 2);
        recorded = Arrays.copyOf(recorded, count * 2);
      }
      if (!repeat)
        matched++;
      held[count] = row;
      repeats[count] = repeat;
      recorded[count++] = record;
    }

    @Override
    protected void closeInput() {
      if (input != null) {
        input.close();
        InputRows.release(ctx, segment);
      }
    }

    /** The rows of the current part, as the plan reads them. */
    private final class Part implements ResultSet {
      /** Whether the last row held waits to be taken by the plan. */
      private boolean waiting;

      /**
       * Holds the next row of the part that needs the plan, with the repeats before it: once the plan ended, the next row whatever it
       * is. False at the end of the part.
       */
      private boolean advance() {
        while (count < limit) {
          final Result row = read();
          if (row == null)
            return false;
          if (!memo) {
            hold(row, false, false);
            return true;
          }

          final Object[] rowKey = OptionalMatchStep.keyValues(row, memoKey);
          final boolean repeats = key != null && OptionalMatchStep.sameKey(rowKey, key);
          if (repeats)
            withoutRepeat = 0;
          if (repeats && keyRecorded) {
            hold(row, true, false);
            if (planEnded)
              return true;
            continue;
          }
          key = rowKey;
          keyRecorded = withoutRepeat < MEMO_PROBATION;
          if (keyRecorded)
            withoutRepeat++;
          hold(row, false, keyRecorded);
          return true;
        }
        return false;
      }

      @Override
      public boolean hasNext() {
        return waiting || (waiting = advance());
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        waiting = false;
        final ResultInternal row = ResultInternal.copyBindings(held[count - 1], names.length + 1);
        row.setProperty(InputRows.ROW_NUMBER, count - 1);
        return row;
      }

      @Override
      public void close() {
        // The run closes the input
      }
    }
  }
}
