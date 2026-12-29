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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.SimpleCypherStatement;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.*;
import com.arcadedb.utility.CollectionUtils;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * Execution step for CALL clause.
 * Invokes ArcadeDB SQL functions and procedures.
 * <p>
 * Syntax:
 * <pre>
 * CALL functionName(arg1, arg2, ...)
 * CALL functionName() YIELD result
 * </pre>
 * <p>
 * Resolution order: registered {@link CypherProcedure} (built-in Neo4j-compatible procedures like
 * {@code db.labels()} and {@code merge.node()} are registered here too, see {@link CypherProcedureRegistry}),
 * then a registered {@link StatelessFunction}, then a {@code DEFINE FUNCTION} library function, then any
 * ArcadeDB SQL function.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CallStep extends AbstractExecutionStep {
  /** What an invocation held ahead of a write takes beside its rows: the pair, the list of the rows with its array, its iterator. */
  private static final int HELD_INVOCATION_BYTES = 160;

  /** The heap of the invocations read is given back once it reaches this many bytes, not one invocation at a time. */
  private static final int GIVE_BACK_BYTES = 16 * 1024;

  /** An invocation held ahead of a write: its input row with its rows, and the bytes charged for them. */
  private record HeldInvocation(Map.Entry<Result, Iterator<?>> pair, long chargedBytes) {
  }

  /** The namespace of an explicit call to a built-in SQL function, {@code CALL sql.abs(-1)}. */
  private static final String SQL_NAMESPACE = "sql";

  /**
   * What a procedure call answers in count-only mode when its stream knows its exact size: the number of rows, with
   * no row materialized.
   */
  private record KnownRowCount(long rows) {
  }

  /**
   * What a void call answers: a procedure that declares no output column, or a function called with no YIELD that answered
   * nothing (null). It adds no column and leaves the row count alone, so its input row goes on unchanged when another clause
   * follows (issue #13537). Only a call that succeeded answers it: a failure under OPTIONAL CALL keeps answering null.
   */
  private static final Object VOID_CALL = new Object();

  /**
   * Marks, in the (input row, rows) pairs of a chained call, an input row a void call passes on unchanged. Its own instance,
   * compared by identity: {@link Collections#emptyIterator()} is a shared singleton that already means "no row" there.
   */
  private static final Iterator<Object> PASS_INPUT_ROW = new Iterator<>() {
    @Override
    public boolean hasNext() {
      return false;
    }

    @Override
    public Object next() {
      throw new NoSuchElementException();
    }
  };

  private boolean countOnlyOptimization = false;
  /** Whether another clause follows this CALL, which is when a void call passes its input rows on (issue #13537). */
  private boolean voidCallKeepsRows     = false;
  /** Whether a chained call runs as its rows are read rather than for every input row up front, see {@link #setRunsAsRowsAreRead}. */
  private boolean runsAsRowsAreRead     = false;
  private final CallClause callClause;
  /**
   * What a chained call that only reads holds when it runs for every input row up front, under the per-operation cap and the heap
   * budget of all the queries (issue #15499). On the step: the close() of a query reaches the steps, not their result sets.
   */
  private OperationHeapLimit heldRowsLimit;
  /**
   * The procedure streams this step has opened and nobody has read to the end. Concurrent because {@link #close()} may be called
   * from a thread other than the one reading the rows.
   */
  private final Set<ProcedureRows> openRows = ConcurrentHashMap.newKeySet();
  /**
   * Computed on first use and reused: one CALL names one procedure and one YIELD (issue #7976). Volatile, and always
   * an immutable set, because an execution plan can be cached and replayed: a racing reader of a plain field could
   * otherwise see a {@link HashSet} whose construction it does not yet see finished. The race itself is harmless -
   * the value is deterministic, so the worst outcome is computing it twice.
   */
  private volatile Set<String> requestedYieldFields;
  private final CypherFunctionFactory functionFactory;
  private final ExpressionEvaluator evaluator;

  public CallStep(final CallClause callClause, final CommandContext context,
                  final CypherFunctionFactory functionFactory) {
    super(context);
    this.callClause = callClause;
    this.functionFactory = functionFactory;
    this.evaluator = new ExpressionEvaluator(functionFactory);
  }

  /** Registers the rows of a procedure's stream with the step, so that {@link #close()} reaches them. */
  private ProcedureRows track(final Stream<ResultInternal> stream, final Iterator<ResultInternal> rows) {
    final ProcedureRows procedureRows = new ProcedureRows(stream, rows);
    openRows.add(procedureRows);
    return procedureRows;
  }

  /**
   * The rows of one procedure's stream, which the step closes: the stream holds whatever the procedure registered with
   * {@link Stream#onClose} (the {@code path.*} walks hold the heap of their frontier) until somebody closes it, and nothing
   * else in the engine does, because the rows are read through an iterator and the stream object is let go (issue #10150).
   * <p>
   * The stream is closed as soon as its rows run out, or reading them fails, so a step that calls a procedure for every input
   * row keeps only the streams still being read; one the consumer abandons (a {@code LIMIT}, a ResultSet closed early) is
   * closed by {@link CallStep#close()}.
   */
  private final class ProcedureRows implements Iterator<ResultInternal> {
    private final Stream<ResultInternal>   stream;
    private final Iterator<ResultInternal> rows;

    private ProcedureRows(final Stream<ResultInternal> stream, final Iterator<ResultInternal> rows) {
      this.stream = stream;
      this.rows = rows;
    }

    @Override
    public boolean hasNext() {
      final boolean more;
      try {
        more = rows.hasNext();
      } catch (final RuntimeException e) {
        closeAfterFailure(stream, e);
        openRows.remove(this);
        throw e;
      }
      if (!more)
        close();
      return more;
    }

    @Override
    public ResultInternal next() {
      try {
        return rows.next();
      } catch (final RuntimeException e) {
        closeAfterFailure(stream, e);
        openRows.remove(this);
        throw e;
      }
    }

    /** Idempotent: the stream is closed by whoever gets here first. */
    private void close() {
      if (openRows.remove(this))
        stream.close();
    }
  }

  /**
   * Enables count-only optimization: when the downstream only needs count(*),
   * the procedure's result stream can be replaced with a fast-counting ResultSet
   * that skips per-row Result object creation.
   * <p>
   * The count is the exact size the procedure's own {@link Stream} reports ({@link Spliterator#SIZED}), taken per
   * invocation. It used to be a hint the procedure left in a query-wide context variable, which a chained CALL
   * overwrote on every input row, so only the rows of the LAST invocation were counted, and which outlived its CALL,
   * so a later CALL could count the rows of an earlier procedure (issue #9453).
   * <p>
   * Contract: enable it only when nothing downstream reads a row's content, its input-row variables or the row
   * order - only how many rows there are, as {@code CypherExecutionPlan#isFollowedByCountOnlyReturn} establishes (a
   * RETURN made of plain {@code count(*)} items and no other clause after the CALL). The counted rows are empty
   * shared placeholders, emitted ahead of the materialized ones.
   */
  public void setCountOnlyOptimization(final boolean enabled) {
    this.countOnlyOptimization = enabled;
  }

  /**
   * Makes a chained call run for an input row when the rows of the one before it were read, instead of for every input row
   * before the first row is handed on. For a call that only reads (issue #15421): run for every input row up front, it held the
   * rows of every invocation at once, charged to no limit - 3.6 million of them for a procedure answering 36 rows over 100,000
   * input rows, which ended the JVM with an {@code OutOfMemoryError} before any step that counts its rows had seen one. The
   * planner asks for it when no later clause writes, or when an eager barrier stands between the call and the next write: the
   * barrier then has the call read for every row before that write, with the rows it holds under both heap limits. A call that
   * can write, and one a later clause writes behind with no barrier, keep running up front: the second holds its rows under the
   * same limits itself (see {@link #holdRowsOfEveryInputRow}).
   */
  public void setRunsAsRowsAreRead(final boolean runsAsRowsAreRead) {
    this.runsAsRowsAreRead = runsAsRowsAreRead;
  }

  /**
   * Tells the step that another clause follows the CALL. A void call (a procedure that declares no output column, or a function
   * with no YIELD that answered null) then passes every input row on once, unchanged, as Neo4j does: {@code CALL
   * apoc.util.sleep(10) RETURN 1 AS x} answers one row, where it used to answer none (issue #13537). A void call that ends the
   * query answers no row, as a standalone {@code CALL voidProcedure()} does in Neo4j.
   */
  public void setVoidCallKeepsRows(final boolean keepsRows) {
    this.voidCallKeepsRows = keepsRows;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    // Check if this is a chained CALL with a previous step
    if (prev != null) {
      return executeChainedCall(context, nRecords);
    }

    // Standalone CALL - execute once
    final Object result = executeCall(context);

    if (result == VOID_CALL) {
      // The CALL starts the query: the row a following clause starts from is the one empty row a void call leaves alone
      if (!voidCallKeepsRows)
        return createEmptyResultSet();
      return new IteratorResultSet(Collections.singletonList(new ResultInternal()).iterator());
    }

    // Convert result to ResultSet
    return convertToResultSet(result, context);
  }

  /**
   * Executes the CALL for each row from the previous step (chained CALL).
   * This enables patterns like:
   * <pre>
   * UNWIND $batch AS row
   * MATCH (a), (b) WHERE elementId(a) = row.source_id AND elementId(b) = row.target_id
   * CALL merge.relationship(a, row.rel_type, {}, row.props, b) YIELD rel
   * RETURN elementId(rel) as id
   * </pre>
   */
  private ResultSet executeChainedCall(final CommandContext context, final int nRecords) {
    // Pull rows from previous step
    // A write procedure can move a node to another type (a label write: apoc.refactor.mergeNodes does when the labels differ),
    // which deletes the record an input row still names. Like the other label-writing steps, the CALL of one creates the
    // statement's map when it is first pulled, and points the rows it answers at the live records. A read procedure or a
    // function moves nothing, and its rows are passed on as they are
    final CypherProcedure procedure = callClause.resolveProcedure();
    final LabelReplacements replacements = procedure != null && procedure.isWriteProcedure() ? LabelReplacements.of(context) : null;
    final ResultSet prevResults = prev.syncPull(context, nRecords);
    final boolean hasYield = callClause.hasYield() && !callClause.isYieldAll();

    // A call that can write runs for every input row before the first of its rows is handed on: a consumer that stops reading
    // (a LIMIT) must not stop the writes, and the rows are pointed at the records as every call left them. A call that only
    // reads runs for an input row when the rows of the one before it were read (see setRunsAsRowsAreRead)
    final Iterator<Map.Entry<Result, Iterator<?>>> pairIter;
    // Rows of the invocations answered by a count alone (count-only mode), emitted ahead of the materialized ones
    long countedRows = 0;
    if (!runsAsRowsAreRead && !SimpleCypherStatement.isWriteProcedureCall(callClause)) {
      pairIter = holdRowsOfEveryInputRow(context, prevResults);
    } else if (!runsAsRowsAreRead) {
      // Each entry pairs the originating inputRow with the procedure's result iterator.
      // Pairing is required so variables carried in from preceding WITH/MATCH clauses
      // can be merged into every yielded result (issue #3996).
      // Capacity is bounded by nRecords (the upstream batch limit); capped at 1M to guard
      // against Integer.MAX_VALUE being passed as a "fetch all" sentinel.
      final List<Map.Entry<Result, Iterator<?>>> allPairs = new ArrayList<>(nRecords > 0 && nRecords < 1000000 ? nRecords : 10);
      while (prevResults.hasNext()) {
        final Map.Entry<Result, Iterator<?>> pair = invokeFor(context, prevResults.next());
        if (pair == null)
          continue;
        if (pair.getValue() instanceof CountedRows counted)
          // Summed per invocation: every input row runs the procedure once and contributes its own rows
          countedRows += counted.rows;
        else
          allPairs.add(pair);
      }
      pairIter = allPairs.iterator();
    } else {
      pairIter = new Iterator<>() {
        private Map.Entry<Result, Iterator<?>> nextPair;

        @Override
        public boolean hasNext() {
          while (nextPair == null && prevResults.hasNext())
            nextPair = invokeFor(context, prevResults.next());
          return nextPair != null;
        }

        @Override
        public Map.Entry<Result, Iterator<?>> next() {
          if (!hasNext())
            throw new NoSuchElementException();
          final Map.Entry<Result, Iterator<?>> pair = nextPair;
          nextPair = null;
          return pair;
        }
      };
      // The call of the first input row runs with the pull, as every call used to: a call that is refused (an unknown index, a
      // null argument) fails the statement when it is run, whether or not its caller reads a row
      pairIter.hasNext();
    }

    // Standard path: lazily iterate through all (inputRow, resultIterator) pairs.
    // Each yielded result is merged with its originating inputRow so that variables
    // from a preceding WITH/MATCH clause remain visible after CALL ... YIELD.
    final boolean optional = callClause.isOptional();
    final Iterator<Result> lazyIter = new Iterator<>() {
      private Result currentInputRow = null;
      private Iterator<?> currentIter = null;
      private boolean currentYielded = false;
      private Result next = null;
      // The rows left of an invocation answered by a count alone, when the call runs as its rows are read: one shared row each
      private long counted = 0;
      private ResultInternal countedRow = null;

      @Override
      public boolean hasNext() {
        while (next == null) {
          if (counted > 0) {
            --counted;
            if (countedRow == null)
              countedRow = new ResultInternal();
            next = countedRow;
            return true;
          }
          if (currentIter != null && currentIter.hasNext()) {
            final ResultInternal converted = convertItemToResult(currentIter.next());
            if (hasYield) {
              // YIELD ... WHERE sees every variable in scope, not only the yielded ones, so it is evaluated against
              // the merged row: evaluated against the yielded fields alone, a predicate on an outer variable read it
              // as null and dropped every row (issue #11008)
              final ResultInternal merged = mergeWithInputRow(currentInputRow, projectYield(converted), replacements);
              if (passesYieldWhere(merged)) {
                currentYielded = true;
                next = merged;
                return true;
              }
            } else {
              currentYielded = true;
              next = mergeWithInputRow(currentInputRow, converted, replacements);
              return true;
            }
          } else if (optional && currentIter != null && !currentYielded) {
            currentYielded = true;
            next = mergeWithInputRow(currentInputRow, nullYieldRow(), replacements);
            return true;
          } else if (pairIter.hasNext()) {
            final Map.Entry<Result, Iterator<?>> pair = pairIter.next();
            if (pair.getValue() instanceof CountedRows countedRows) {
              currentInputRow = null;
              currentIter = null;
              counted = countedRows.rows;
              continue;
            }
            if (pair.getValue() == PASS_INPUT_ROW) {
              // A void call: the input row itself, with no column added
              currentInputRow = null;
              currentIter = null;
              next = pair.getKey();
              return true;
            }
            currentInputRow = pair.getKey();
            currentIter = pair.getValue();
            currentYielded = false;
          } else {
            // Every row was handed on: nothing is held anymore, even if the consumer keeps the result set open
            currentInputRow = null;
            currentIter = null;
            releaseHeldRows();
            return false;
          }
        }
        return true;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result r = next;
        next = null;
        return r;
      }
    };

    return countedRows > 0 ? countedRowsThen(countedRows, lazyIter) : new IteratorResultSet(lazyIter);
  }

  /**
   * Runs a call that only reads for every input row before the first of its rows is handed on, for a later clause that writes with
   * no eager barrier in between: a procedure may read anything, and it reads for every row before that write. The rows of an
   * invocation are read, and its stream closed, as soon as another input row follows, and they are held under both heap limits,
   * with the input row they are merged with: a statement that holds too many is refused instead of exhausting the heap (issue
   * #15499). The rows of the last invocation are read as they are handed on, as those of a call that streams are: they are not
   * held behind another's, and the only call of a statement can answer any number of them.
   *
   * @return the (input row, rows) pairs, each let go of once it is read, with the heap charged for it: a later step that holds the
   * rows charges them itself
   */
  private Iterator<Map.Entry<Result, Iterator<?>>> holdRowsOfEveryInputRow(final CommandContext context, final ResultSet prevResults) {
    final ArrayDeque<HeldInvocation> held = new ArrayDeque<>();
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    if (heldRowsLimit == null)
      heldRowsLimit = OperationHeapLimit.of(context, "procedure call rows ahead of a write");
    // On their own: the size of most elements is the average of one in many, and a sample taken at a fixed pace over the two kinds
    // of row in turn would only ever meet one of them
    final OperationHeapLimit inputRowsLimit = heldRowsLimit.child("input rows of a procedure call");
    try {
      long rowsHeld = 0;
      while (prevResults.hasNext()) {
        guard.check();
        final Map.Entry<Result, Iterator<?>> pair = invokeFor(context, prevResults.next());
        if (pair == null)
          continue;
        final Iterator<?> rows = pair.getValue();
        if (rows instanceof CountedRows || !prevResults.hasNext()) {
          held.add(new HeldInvocation(pair, 0L));
          continue;
        }

        final long chargedBefore = heldRowsLimit.getChargedBytes();

        if (rows == PASS_INPUT_ROW) {
          heldRowsLimit.check(++rowsHeld);
          inputRowsLimit.chargeElement(pair.getKey(), HELD_INVOCATION_BYTES);
          held.add(new HeldInvocation(pair, heldRowsLimit.getChargedBytes() - chargedBefore));
          continue;
        }

        final long begin = context.isProfiling() ? System.nanoTime() : 0;
        final List<Object> read = new ArrayList<>();
        while (rows.hasNext()) {
          guard.check();
          final Object row = rows.next();
          read.add(row);
          heldRowsLimit.add(++rowsHeld, row);
        }
        if (context.isProfiling())
          cost += System.nanoTime() - begin;

        if (read.isEmpty()) {
          if (!callClause.isOptional())
            continue;
          // The input row goes on once, with the null row
          ++rowsHeld;
        }
        heldRowsLimit.check(rowsHeld);
        inputRowsLimit.chargeElement(pair.getKey(), HELD_INVOCATION_BYTES);
        held.add(new HeldInvocation(Map.entry(pair.getKey(), read.iterator()), heldRowsLimit.getChargedBytes() - chargedBefore));
      }
    } catch (final RuntimeException e) {
      held.clear();
      releaseHeldRows();
      for (final ProcedureRows rows : openRows)
        if (openRows.remove(rows))
          closeAfterFailure(rows.stream, e);
      throw e;
    }

    return new Iterator<>() {
      // The invocation being read, and those read before it whose heap was not given back yet
      private long bytesInUse = 0;
      private long bytesRead  = 0;

      @Override
      public boolean hasNext() {
        return !held.isEmpty();
      }

      @Override
      public Map.Entry<Result, Iterator<?>> next() {
        // Asked for once the rows of the invocation before were all read
        final HeldInvocation next = held.remove();
        bytesRead += bytesInUse;
        bytesInUse = next.chargedBytes();
        if (bytesRead >= GIVE_BACK_BYTES) {
          heldRowsLimit.release(bytesRead);
          bytesRead = 0;
        }
        return next.pair();
      }
    };
  }

  private void releaseHeldRows() {
    if (heldRowsLimit != null)
      heldRowsLimit.release();
  }

  /**
   * Runs the call for one input row of a chained call.
   *
   * @return the input row paired with the rows the call answered for it ({@link #PASS_INPUT_ROW} for a void call that passes the
   * row on, a {@link CountedRows} for a call answered by its row count alone), or {@code null} when the row yields nothing
   */
  private Map.Entry<Result, Iterator<?>> invokeFor(final CommandContext context, final Result inputRow) {
    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      if (context.isProfiling())
        rowCount++;

      final Object callResult = executeCall(context, inputRow);

      if (callResult == VOID_CALL)
        // The input row goes on unchanged, once, OPTIONAL or not: there is no yield column to bind
        return voidCallKeepsRows ? Map.entry(inputRow, PASS_INPUT_ROW) : null;

      if (callResult instanceof KnownRowCount known)
        return known.rows() > 0 ? Map.entry(inputRow, new CountedRows(known.rows())) : null;

      if (callResult == null)
        // No rows: the lazy iterator answers the input row's null row
        return callClause.isOptional() ? Map.entry(inputRow, Collections.emptyIterator()) : null;

      final Iterator<?> iter;
      if (callResult instanceof Iterator)
        iter = (Iterator<?>) callResult;
      else if (callResult instanceof Collection)
        iter = ((Collection<?>) callResult).iterator();
      else
        iter = Collections.singletonList(callResult).iterator();
      return Map.entry(inputRow, iter);
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /**
   * Stands, in the (input row, rows) pairs of a chained call, for the rows of an invocation answered by their count alone
   * (count-only mode): no row to read, only how many there are.
   */
  private static final class CountedRows implements Iterator<Object> {
    private final long rows;

    private CountedRows(final long rows) {
      this.rows = rows;
    }

    @Override
    public boolean hasNext() {
      return false;
    }

    @Override
    public Object next() {
      throw new NoSuchElementException();
    }
  }

  /**
   * Count-only fast path: {@code rows} shared empty results, then whatever {@code rest} yields. Downstream only counts
   * the rows (see {@code CypherExecutionPlan#isFollowedByCountOnlyReturn}), so one shared result stands for all of
   * them instead of one Result object per row.
   */
  private static ResultSet countedRowsThen(final long rows, final Iterator<Result> rest) {
    final ResultInternal sharedResult = new ResultInternal();
    return new ResultSet() {
      private long remaining = rows;

      @Override
      public boolean hasNext() {
        return remaining > 0 || rest.hasNext();
      }

      @Override
      public Result next() {
        if (remaining > 0) {
          --remaining;
          return sharedResult;
        }
        return rest.next();
      }

      @Override
      public void close() {
      }
    };
  }

  /**
   * Merges the call result with the input row properties.
   * The input row properties are preserved, and call result properties are added.
   *
   * @param replacements the statement's label replacements when the CALL runs a write procedure, else {@code null}
   */
  private static ResultInternal mergeWithInputRow(final Result inputRow, final ResultInternal callResult,
      final LabelReplacements replacements) {
    final ResultInternal merged = new ResultInternal();

    // Copy input row properties
    if (inputRow != null) {
      for (final String prop : inputRow.getPropertyNames()) {
        merged.setProperty(prop, inputRow.getProperty(prop));
      }
    }

    // Add call result properties
    if (callResult != null) {
      for (final String prop : callResult.getPropertyNames()) {
        merged.setProperty(prop, callResult.getProperty(prop));
      }
    }

    // The call has run for every input row of this pull by now, so the row follows every move the pull made, as a row does after
    // SET n:Label: the clauses after the CALL read the live node under the alias they were matched by. A row of an earlier pull,
    // already handed downstream, is pointed at the live records when the write statement ends (redirectHeldRows)
    if (replacements != null)
      replacements.redirect(merged);

    return merged;
  }

  /**
   * Executes the CALL and returns the raw result.
   */
  private Object executeCall(final CommandContext context) {
    return executeCall(context, null);
  }

  /**
   * Executes the CALL with optional input row context.
   */
  private Object executeCall(final CommandContext context, final Result inputRow) {
    final String procedureName = callClause.getProcedureName();
    final String simpleName = callClause.getSimpleName();
    final String namespace = callClause.getNamespace();

    // Evaluate arguments (with input row context for variable resolution)
    final List<Object> args = new ArrayList<>();
    for (final Expression argExpr : callClause.getArguments()) {
      args.add(evaluator.evaluate(argExpr, inputRow, context));
    }

    // Check the procedure registry first (built-in Neo4j-compatible procedures like db.labels() are registered
    // here too, so their declared yield fields are available to CypherSemanticValidator for YIELD * - issue #6148)
    final CypherProcedure procedure = callClause.resolveProcedure();
    if (procedure != null)
      return executeProcedure(procedure, args.toArray(), inputRow, context);

    // Check the function registry
    final StatelessFunction function = CypherFunctionRegistry.get(procedureName);
    if (function != null)
      return executeFunction(function, args.toArray(), context);

    // The ArcadeDB SQL function the CALL names in full ("vector.neighbors", or "abs" unqualified), or the one the explicit "sql."
    // prefix names ("sql.abs", "sql.geo.asText"), as in expression position, answers before a user-defined function: a built-in is
    // always the one a call by its name runs. Never the last segment of any other qualified name: CALL apoc.atomic.concat(n, 'p',
    // 'x') ran the SQL concat() and answered no row without writing anything, and CALL nosuch.max(1, 2) answered 2, where Neo4j
    // refuses both with ProcedureNotFound (issue #12110)
    final String sqlFunctionName = procedureName.regionMatches(true, 0, SQL_NAMESPACE + ".", 0, SQL_NAMESPACE.length() + 1) ?
        procedureName.substring(SQL_NAMESPACE.length() + 1) :
        procedureName;
    if (functionFactory.getSQLFunctionFactory().hasFunction(sqlFunctionName))
      return callSQLFunction(sqlFunctionName, args, context);

    // Try to call as custom function (DEFINE FUNCTION)
    // Decided by whether the function exists, not by what it returned: a defined function answering null used to fall through
    // to the SQL functions and be refused as unknown
    if (!namespace.isEmpty() && context.getDatabase().getSchema().hasFunctionLibrary(namespace)
        && context.getDatabase().getSchema().getFunctionLibrary(namespace).hasFunction(simpleName))
      return callCustomFunction(namespace, simpleName, args, context);

    // A name nothing answers is refused as unknown
    return callSQLFunction(sqlFunctionName, args, context);
  }

  /**
   * The declared yield fields this CALL is going to read, for {@link CypherProcedure#execute(Object[], Result,
   * CommandContext, Set)} to skip producing the rest (issue #7976).
   * <p>
   * A CALL with no YIELD, or with YIELD *, reads everything. A YIELD naming fields narrows to those. A YIELD WHERE
   * needs nothing extra: it is evaluated on the already-projected row, so every field it can name is one the YIELD
   * items already asked for.
   * <p>
   * A name that is not one of the procedure's declared fields is dropped rather than passed through: the set is
   * defined as a subset of {@link CypherProcedure#getYieldFields()}, and a procedure comparing against its own field
   * names must not have to guess at what else might be in there. The result is never empty - a YIELD that names
   * nothing the procedure declares is a semantic error caught upstream, and if one ever reached here, asking for
   * everything is the answer that cannot produce a wrong result.
   */
  private Set<String> requestedYieldFields(final CypherProcedure procedure) {
    // The CALL names one procedure and one YIELD, so the answer is the same for every input row that reaches here
    if (requestedYieldFields != null)
      return requestedYieldFields;

    final List<String> declared = procedure.getYieldFields();
    if (declared == null || declared.isEmpty())
      return requestedYieldFields = Set.of();

    // isYieldAll() IS "hasYield() with no items", so an empty item list is already covered by it
    if (!callClause.hasYield() || callClause.isYieldAll())
      return requestedYieldFields = Set.copyOf(declared);

    final Set<String> requested = new HashSet<>(declared.size());
    for (final CallClause.YieldItem yieldItem : callClause.getYieldItems())
      if (declared.contains(yieldItem.getFieldName()))
        requested.add(yieldItem.getFieldName());

    return requestedYieldFields = Set.copyOf(requested.isEmpty() ? declared : requested);
  }

  /**
   * Executes a registered procedure.
   * Returns an Iterator for lazy evaluation to avoid materializing large result sets into memory.
   * <p>
   * A write procedure (e.g. merge.node, apoc.refactor.mergeNodes) mutates the graph synchronously inside
   * {@link CypherProcedure#execute}, the same way {@code SetStep}/{@code DeleteStep}/etc. mutate it, and like them it
   * runs in the statement's transaction: a statement that calls one is a write statement, which
   * {@code OpenCypherQueryEngine} runs in one transaction when the caller has none open (issues #6073, #10190).
   */
  private Object executeProcedure(final CypherProcedure procedure, final Object[] args,
                                   final Result inputRow, final CommandContext context) {
    // The stream the procedure answered, for the paths out of here that leave it open: a failure, and a call answered by a count
    Stream<ResultInternal> resultStream = null;
    try {
      procedure.validateArgs(args);

      resultStream = procedure.execute(args, inputRow, context, requestedYieldFields(procedure))
          .map(this::convertProcedureResultToInternal);

      if (declaresNoOutput(procedure)) {
        // A void procedure: whatever its stream holds is drained, for the work a lazy stream does while it is read, then the
        // stream is closed. Not answered by a count either: the rows a void call leaves are its input rows (issue #13537)
        final Iterator<ResultInternal> rows = resultStream.iterator();
        while (rows.hasNext())
          rows.next();
        resultStream.close();
        return VOID_CALL;
      }

      // Count-only mode: a stream that knows its exact size answers the count without producing a single row. Only
      // for a read procedure, whose rows carry no side effect, and only without YIELD WHERE, which drops rows the
      // size still counts. An empty stream takes the ordinary path, where OPTIONAL CALL turns it into its null row.
      if (countOnlyOptimization && !procedure.isWriteProcedure() && callClause.getYieldWhere() == null) {
        final Spliterator<ResultInternal> rows = resultStream.spliterator();
        final long size = rows.getExactSizeIfKnown();
        if (size > 0) {
          // The rows are never read: the stream is done with
          resultStream.close();
          return new KnownRowCount(size);
        }
        return track(resultStream, Spliterators.iterator(rows));
      }

      // Kept lazy instead of collected to a list, so a procedure that yields many results does not exhaust the memory: the
      // statement's transaction is committed only once the write statement has been drained to its end
      return track(resultStream, resultStream.iterator());
    } catch (final NeedRetryException | HeapLimitExceededException | QueryHeapBudgetExceededException refusal) {
      closeAfterFailure(resultStream, refusal);
      // a conflict is not "no rows" either: it keeps its type, OPTIONAL or not, for Database.transaction(..., retries) (#9487).
      // Nor is a refusal of the heap limits, which says the query asked for too much, not that the call found nothing (#10160)
      throw refusal;
    } catch (final CommandParsingException | UnknownProcedureException clientError) {
      closeAfterFailure(resultStream, clientError);
      // OPTIONAL suppresses "no rows", not "your call is malformed": a wrong argument count or a bad argument type is
      // the same mistake inside OPTIONAL CALL as outside it, and answering null there would hide it behind a result
      // that looks legitimately empty. Matches Neo4j, where OPTIONAL CALL is about cardinality (issue #5602). So is a
      // procedure nothing answers, named by the statement a procedure such as apoc.do.when runs: it is not a
      // CommandParsingException, and it is rethrown as it is too (issue #13808).
      throw clientError;
    } catch (final Exception e) {
      closeAfterFailure(resultStream, e);
      if (callClause.isOptional())
        return null;
      throw new CommandExecutionException("Error executing procedure: " + procedure.getName() + causeMessage(e), e);
    }
  }

  /** A void procedure, in Neo4j's terms: one that declares no output column. */
  private static boolean declaresNoOutput(final CypherProcedure procedure) {
    final List<String> fields = procedure.getYieldFields();
    return fields == null || fields.isEmpty();
  }

  /**
   * What a function call answers: {@link #VOID_CALL} for a call with no YIELD that answered null (a function such as
   * {@code apoc.util.sleep} that has nothing to answer), otherwise the value. A YIELD asks for a column that a null answer does
   * not hold, so a call under YIELD that answered null keeps answering no row.
   */
  private Object functionResult(final Object value) {
    return value == null && !callClause.hasYield() ? VOID_CALL : value;
  }

  /**
   * Converts a procedure Result to ResultInternal for consistency.
   */
  private ResultInternal convertProcedureResultToInternal(final Result result) {
    if (result instanceof ResultInternal) {
      return (ResultInternal) result;
    }
    final ResultInternal internal = new ResultInternal();
    for (final String prop : result.getPropertyNames()) {
      internal.setProperty(prop, result.getProperty(prop));
    }
    return internal;
  }

  /**
   * Executes a registered function.
   */
  private Object executeFunction(final StatelessFunction function, final Object[] args,
                                  final CommandContext context) {
    try {
      function.validateArgs(args);
      final Object value = function.execute(args, context);
      // The function of a void procedure ran for what it checks or does: what it answers in expression position is not a row of the
      // call (issue #13798). A call that names YIELD asks for that value: answering nothing there would drop every input row, and
      // with them the clauses behind the call, a write included.
      return functionResult(function.isVoidProcedure() && !callClause.hasYield() ? null : value);
    } catch (final CommandParsingException | TypeMismatchException clientError) {
      // OPTIONAL suppresses "no rows", not "your call is malformed": a wrong argument count or a bad argument type is
      // the same mistake inside OPTIONAL CALL as outside it, and answering null there would hide it behind a result
      // that looks legitimately empty. Matches Neo4j, where OPTIONAL CALL is about cardinality (issue #5602). A bad argument
      // type known only at run time is a TypeMismatchException, which is not a CommandParsingException: it is rethrown as it
      // is too, so it keeps the class every protocol maps to its type error (issue #13726).
      throw clientError;
    } catch (final NeedRetryException | HeapLimitExceededException | QueryHeapBudgetExceededException refusal) {
      // a conflict keeps its type, OPTIONAL or not: Database.transaction(..., retries) retries on it (#9487). So does a refusal of
      // the heap limits (#10160)
      throw refusal;
    } catch (final Exception e) {
      if (callClause.isOptional())
        return null;
      throw new CommandExecutionException("Error executing function: " + function.getName() + causeMessage(e), e);
    }
  }

  /**
   * The message of the failure a procedure or function raised, for the error that wraps it: a driver shows the wrapper's
   * message only, and the cause is often the whole point - {@code apoc.util.validate}'s is the text the query itself chose
   * to abort with (issue #11114). Neo4j reports it the same way ({@code Failed to invoke procedure ...: Caused by: ...}).
   */
  private static String causeMessage(final Exception e) {
    final String message = e.getMessage();
    return message != null && !message.isEmpty() ? ": " + message : "";
  }

  /**
   * Calls a custom function defined via DEFINE FUNCTION.
   * Custom functions are stored in the schema's function library.
   *
   * @return the function result, or null if function not found
   */
  private Object callCustomFunction(final String libraryName, final String functionName,
                                     final List<Object> args, final CommandContext context) {
    try {
      // Check if the library exists
      if (!context.getDatabase().getSchema().hasFunctionLibrary(libraryName))
        return null;

      // Get the function from the library
      final FunctionDefinition function =
          context.getDatabase().getSchema().getFunction(libraryName, functionName);
      if (function == null)
        return null;

      // Execute the function with arguments
      final Object result = StatementDeadlineScope.call(function, args.toArray(), context);
      if (result == null)
        return functionResult(null);

      // If the function returns a scalar and YIELD is specified, wrap it with the expected field name
      if (callClause.hasYield() && !callClause.isYieldAll()) {
        // Check if result is already structured (Map, Document, Result)
        if (!(result instanceof Map) && !(result instanceof Document) &&
            !(result instanceof Result) && !(result instanceof Collection) &&
            !(result instanceof Iterator)) {
          // Scalar result - wrap it using the first YIELD field name
          if (!callClause.getYieldItems().isEmpty()) {
            final String fieldName = callClause.getYieldItems().get(0).getFieldName();
            return CollectionUtils.singletonMap(fieldName, result);
          }
        }
      }

      return result;
    } catch (final NeedRetryException | HeapLimitExceededException | QueryHeapBudgetExceededException refusal) {
      // a conflict keeps its type, OPTIONAL or not: Database.transaction(..., retries) retries on it (#9487). So does a refusal of
      // the heap limits (#10160)
      throw refusal;
    } catch (final TimeoutException | QueryTerminatedException stopped) {
      // the statement has to stop, OPTIONAL or not: it is not a failure of the function
      throw stopped;
    } catch (final Exception e) {
      if (callClause.isOptional())
        return null;
      throw new CommandExecutionException("Error executing custom function: " + libraryName + "." + functionName, e);
    }
  }

  /**
   * Calls an ArcadeDB SQL function.
   */
  private Object callSQLFunction(final String functionName, final List<Object> args,
                                  final CommandContext context) {
    // Try to get the function from factory
    // A name nothing answers is the caller's mistake, which Neo4j refuses with ProcedureNotFound, OPTIONAL or not: OPTIONAL CALL
    // suppresses "no rows", not "your call names nothing", the same reasoning that refuses a malformed argument above (issue
    // #5602). It was a plain CommandExecutionException, a server fault on every protocol (Bolt UnknownError, Postgres XX000), and
    // answered null under OPTIONAL as if the procedure had found no row (issue #11384)
    final SQLFunction function = functionFactory.getSQLFunctionFactory().hasFunction(functionName) ?
        functionFactory.getSQLFunctionFactory().getFunctionInstance(functionName) :
        null;
    if (function == null)
      throw new UnknownProcedureException(callClause.getProcedureName(), "Unknown procedure/function: " + callClause.getProcedureName());

    // Execute the function: a null answer with no YIELD is a void call
    return functionResult(function.execute(null, null, null, args.toArray(), context));
  }

  /**
   * Converts the call result to a ResultSet.
   */
  private ResultSet convertToResultSet(final Object result, final CommandContext context) {
    final boolean optional = callClause.isOptional();
    if (result == null && !optional)
      return createEmptyResultSet();

    if (result instanceof ResultSet) {
      // Already a ResultSet
      return (ResultSet) result;
    }

    if (result instanceof KnownRowCount known)
      return countedRowsThen(known.rows(), Collections.emptyIterator());

    // Build a lazy iterator that converts items on demand without pre-materializing
    final Iterator<?> sourceIter;
    if (result == null) {
      // OPTIONAL CALL with no rows: the lazy iterator below answers the null row
      sourceIter = Collections.emptyIterator();
    } else if (result instanceof Iterator) {
      sourceIter = (Iterator<?>) result;
    } else if (result instanceof Collection) {
      sourceIter = ((Collection<?>) result).iterator();
    } else {
      // Single result
      sourceIter = Collections.singletonList(result).iterator();
    }

    final boolean hasYield = callClause.hasYield() && !callClause.isYieldAll();

    // Standard path: apply YIELD filtering lazily
    final Iterator<Result> lazyIter = new Iterator<>() {
      private boolean yielded = false;
      private Result next = null;

      @Override
      public boolean hasNext() {
        while (next == null && sourceIter.hasNext()) {
          final ResultInternal converted = convertItemToResult(sourceIter.next());
          if (hasYield) {
            final ResultInternal filtered = applyYieldToSingleResult(converted);
            if (filtered != null) {
              yielded = true;
              next = filtered;
              return true;
            }
          } else {
            yielded = true;
            next = converted;
            return true;
          }
        }
        if (next == null && optional && !yielded) {
          yielded = true;
          next = nullYieldRow();
        }
        return next != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result r = next;
        next = null;
        return r;
      }
    };

    return new IteratorResultSet(lazyIter);
  }

  /**
   * The row an OPTIONAL CALL answers for an input row the procedure yielded no row for - none at all, or none that
   * passed YIELD WHERE - the way OPTIONAL MATCH answers a pattern with no match: every yielded name bound to null.
   * It deliberately skips YIELD WHERE, which a row of nulls can never pass; the caller merges it with the input row.
   * {@code YIELD *} (and no YIELD) names no field, so the null row binds every field the procedure declares.
   */
  private ResultInternal nullYieldRow() {
    final ResultInternal row = new ResultInternal();
    if (callClause.hasYield() && !callClause.isYieldAll()) {
      for (final CallClause.YieldItem yieldItem : callClause.getYieldItems())
        row.setProperty(yieldItem.getOutputName(), null);
    } else {
      final CypherProcedure procedure = callClause.resolveProcedure();
      if (procedure != null && procedure.getYieldFields() != null)
        for (final String field : procedure.getYieldFields())
          row.setProperty(field, null);
    }
    return row;
  }

  /**
   * Applies YIELD field filtering to a single result.
   * Returns null if the result is filtered out by YIELD WHERE.
   */
  private ResultInternal applyYieldToSingleResult(final ResultInternal input) {
    final ResultInternal output = projectYield(input);
    return passesYieldWhere(output) ? output : null;
  }

  /** Renames the yielded fields to their output names, dropping the fields YIELD does not name. */
  private ResultInternal projectYield(final ResultInternal input) {
    final ResultInternal output = new ResultInternal();
    for (final CallClause.YieldItem yieldItem : callClause.getYieldItems())
      output.setProperty(yieldItem.getOutputName(), input.getProperty(yieldItem.getFieldName()));
    return output;
  }

  private boolean passesYieldWhere(final Result row) {
    return callClause.getYieldWhere() == null || callClause.getYieldWhere().getConditionExpression().evaluate(row, context);
  }

  /**
   * Converts a single item to a Result.
   */
  @SuppressWarnings("unchecked")
  private ResultInternal convertItemToResult(final Object item) {
    // If already a ResultInternal (e.g., from procedure execution), return it directly
    if (item instanceof ResultInternal ri)
      return ri;

    final ResultInternal result = new ResultInternal();

    if (item instanceof Map) {
      // Map - copy all entries
      for (final Map.Entry<?, ?> entry : ((Map<?, ?>) item).entrySet()) {
        result.setProperty(String.valueOf(entry.getKey()), entry.getValue());
      }
    } else if (item instanceof Document) {
      // Document - copy all properties
      final Document doc = (Document) item;
      for (final String prop : doc.getPropertyNames()) {
        result.setProperty(prop, doc.get(prop));
      }
    } else if (item instanceof Identifiable) {
      // RID or record
      result.setProperty("value", item);
    } else {
      // Scalar value
      result.setProperty("value", item);
    }

    return result;
  }

  /**
   * Applies YIELD field filtering to results (legacy batch method, kept for compatibility).
   */
  private ResultSet applyYieldFiltering(final List<ResultInternal> results) {
    final List<ResultInternal> filteredResults = new ArrayList<>();

    for (final ResultInternal input : results) {
      final ResultInternal output = applyYieldToSingleResult(input);
      if (output != null)
        filteredResults.add(output);
    }

    return new IteratorResultSet(filteredResults.iterator());
  }

  private ResultSet createEmptyResultSet() {
    return new ResultSet() {
      @Override
      public boolean hasNext() {
        return false;
      }

      @Override
      public Result next() {
        throw new NoSuchElementException();
      }

      @Override
      public void close() {
      }
    };
  }

  /**
   * Closes the streams of the procedures this step called whose rows were not read to the end, which gives back what they hold
   * (issue #10150), gives back the heap of the rows held ahead of a later write, then closes the steps before it.
   */
  @Override
  public void close() {
    releaseHeldRows();
    RuntimeException failure = null;
    for (final ProcedureRows rows : openRows)
      try {
        rows.close();
      } catch (final RuntimeException e) {
        if (failure == null)
          failure = e;
        else
          failure.addSuppressed(e);
      }
    try {
      super.close();
    } catch (final RuntimeException e) {
      if (failure == null)
        failure = e;
      else
        failure.addSuppressed(e);
    }
    if (failure != null)
      throw failure;
  }

  /** Closes {@code stream} after {@code failure}, which is the error the caller gets: one more from the close is suppressed into it. */
  private static void closeAfterFailure(final Stream<?> stream, final Throwable failure) {
    if (stream == null)
      return;
    try {
      stream.close();
    } catch (final RuntimeException e) {
      failure.addSuppressed(e);
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = "  ".repeat(Math.max(0, depth * indent));
    builder.append(ind);
    builder.append("+ CALL ").append(callClause.getProcedureName());

    if (!callClause.getArguments().isEmpty())
      builder.append("(").append(callClause.getArguments().size()).append(" args)");
    else
      builder.append("()");

    if (callClause.hasYield()) {
      builder.append(" YIELD ");
      if (callClause.isYieldAll())
        builder.append("*");
      else
        builder.append(callClause.getYieldItems().size()).append(" fields");
    }

    if (context.isProfiling())
      builder.append(" (").append(getCostFormatted()).append(")");

    return builder.toString();
  }
}
