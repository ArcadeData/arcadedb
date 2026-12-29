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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;

/**
 * Physical operator that produces a Cartesian product of two independent operators.
 * Used for multi-MATCH queries where each MATCH has independent single-node patterns
 * (e.g., MATCH (a:T) WHERE a.id=$x MATCH (b:T) WHERE b.id=$y CREATE ...).
 * <p>
 * For point lookups (index seeks returning 1 row each), this is O(1) - it simply
 * merges the properties of both results into a single row.
 * <p>
 * The right input is pulled lazily and buffered as it is consumed, so the first row costs one right
 * row rather than the whole right side, and a consumer that stops early (a LIMIT above this operator)
 * never pays for the rows it did not ask for. The buffer is what lets the second and later left rows
 * replay the right side without re-executing it. Both children are closed once - on exhaustion, or on
 * {@code close()}, whichever comes first (issue #7010).
 * <p>
 * The first row asks the side estimated cheaper for a row before the other side is even opened, so an empty side ends
 * the product without the other side paying for a row of its own (issue #15455).
 * <p>
 * The buffer is a {@link RowBuffer}: past a few thousand rows it holds the records of a read-only statement by RID
 * instead of in full (issue #8583), and the rows it holds count against
 * {@link com.arcadedb.GlobalConfiguration#QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP}, past which the query fails
 * instead of the server running out of memory (issue #8585). A product onto the input rows of a run of MATCH clauses
 * ({@link #setReexecuteRightPastBudget}) does not fail there: it drops its buffer and executes its right side again for each
 * later left row, as the steps walk their pattern again for each input row (#15778).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CartesianProduct extends AbstractPhysicalOperator {
  private final PhysicalOperator right;
  private final BiPredicate<Result, Result> pairFilter;
  /** Rows of the right side held in full before the buffer turns compact; 0 never compacts. */
  private int compactAfterRows = 0;
  /** Whether the right side is executed again for each left row once the buffer passes its budget, instead of failing. */
  private boolean reexecuteRightPastBudget = false;
  private boolean oneLeftRow               = false;
  /** The most rows of the right side kept for the next runs, as many as {@link ValueHashJoin} keeps. */
  private static final int        MAX_KEPT_ROWS = 200_000;
  private static final AtomicLong NEXT_ID       = new AtomicLong();
  private final String            keptKey       = "cypher.product." + NEXT_ID.getAndIncrement();
  private       boolean           keepRight     = false;

  public CartesianProduct(final PhysicalOperator left, final PhysicalOperator right,
                          final double estimatedCost, final long estimatedCardinality) {
    this(left, right, estimatedCost, estimatedCardinality, null);
  }

  /**
   * @param pairFilter when non-null, tested against every candidate (left, right) pair before it is
   *                    merged into a row; a pair for which it returns {@code false} is skipped
   *                    without ever allocating the merged row
   */
  public CartesianProduct(final PhysicalOperator left, final PhysicalOperator right,
                          final double estimatedCost, final long estimatedCardinality,
                          final BiPredicate<Result, Result> pairFilter) {
    super(left, estimatedCost, estimatedCardinality);
    this.right = right;
    this.pairFilter = pairFilter;
  }

  /**
   * Lets the buffer of the right side turn compact past {@code compactAfterRows} rows (see {@link RowBuffer}). Only a
   * statement that does not write may: the planner decides.
   */
  public void setCompactAfterRows(final int compactAfterRows) {
    this.compactAfterRows = compactAfterRows;
  }

  /**
   * Past the budget of its buffer ({@link com.arcadedb.GlobalConfiguration#QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP}, or the heap
   * budget of the query), the product drops the buffer and executes its right input again for each later left row instead of
   * failing the query (#15778): the rows and their order are the ones of the buffered product, the work is a right side per
   * left row. Off by default.
   */
  public void setReexecuteRightPastBudget(final boolean reexecuteRightPastBudget) {
    this.reexecuteRightPastBudget = reexecuteRightPastBudget;
  }

  public boolean isReexecuteRightPastBudget() {
    return reexecuteRightPastBudget;
  }

  /**
   * Marks the left input as giving at most one row, as the planner knows it (#15778): with {@link #setReexecuteRightPastBudget}, the
   * right input is then streamed to the first left row and never buffered. A second left row, which the planner did not expect, is
   * crossed with the right input executed again and buffered from then on: the rows are the same, the left input is never asked for
   * a row before it is needed.
   */
  public void setOneLeftRow(final boolean oneLeftRow) {
    this.oneLeftRow = oneLeftRow;
  }

  public boolean isOneLeftRow() {
    return oneLeftRow;
  }

  /**
   * Keeps the rows of the right input for the next runs on the same context, those of the body of a subquery for the next outer rows
   * (#15593): the second run records them, the later ones read nothing. The steps keep the candidates of a scan in the same way. The
   * rows are charged to the query, which holds them until it ends, and are not kept past its budget. Only for a statement that writes
   * nothing.
   */
  public void setKeepRight(final boolean keepRight) {
    this.keepRight = keepRight;
  }

  public boolean isKeepRight() {
    return keepRight;
  }

  /** What the runs of one context share, see {@link #setKeepRight}. */
  private static final class KeptRight {
    private boolean   ranBefore;
    private boolean   declined;
    /** The whole right input, null until a run read it to its end. */
    private RowBuffer rows;
  }

  /** The rows of the right input: executed, or the ones an earlier run kept. */
  private ResultSet openRight(final CommandContext context, final int nRecords) {
    if (!keepRight)
      return right.execute(context, nRecords);
    KeptRight kept = (KeptRight) context.getCachedValue(keptKey);
    if (kept == null) {
      kept = new KeptRight();
      context.setCachedValue(keptKey, kept);
    }
    if (kept.rows != null)
      return replay(kept.rows);
    if (!kept.ranBefore || kept.declined) {
      // Most bodies run once, or stop at their first row: the first run costs no memory
      kept.ranBefore = true;
      return right.execute(context, nRecords);
    }
    return record(right.execute(context, nRecords), kept, new RowBuffer(null, OperationHeapLimit.of(context, "Cartesian product"),
        0));
  }

  private static ResultSet replay(final RowBuffer rows) {
    return new ResultSet() {
      private int index = 0;

      @Override
      public boolean hasNext() {
        return index < rows.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return rows.get(index++);
      }
    };
  }

  /** Passes the rows on and records them; they are kept once the last one is read, and dropped when the run stops before it. */
  private static ResultSet record(final ResultSet rows, final KeptRight kept, final RowBuffer buffer) {
    return new ResultSet() {
      private boolean recording = true;

      @Override
      public boolean hasNext() {
        if (rows.hasNext())
          return true;
        if (recording) {
          recording = false;
          kept.rows = buffer;
        }
        return false;
      }

      @Override
      public Result next() {
        final Result row = rows.next();
        if (recording)
          try {
            if (buffer.size() < MAX_KEPT_ROWS)
              buffer.add(row);
            else
              decline();
          } catch (final HeapLimitExceededException | QueryHeapBudgetExceededException e) {
            decline();
          }
        return row;
      }

      private void decline() {
        kept.declined = true;
        drop();
      }

      private void drop() {
        recording = false;
        buffer.clear();
      }

      @Override
      public void close() {
        if (recording)
          drop();
        rows.close();
      }
    };
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    return execute(context, nRecords, null);
  }

  /** The pairs {@code condition} holds for, all of them when it is null: the filter above the product, tested without a row per pair. */
  ResultSet execute(final CommandContext context, final int nRecords, final BooleanExpression condition) {
    // A cartesian product emits |right| rows per left row without touching a source, so guarding the scans
    // below it bounds nothing here: the check has to be on the row this operator itself produces (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final boolean rightFirst = asksRightSideFirst();

    return new ResultSet() {
      private ResultSet leftResults = null;
      private ResultSet rightResults = null;
      private RowBuffer rightBuffer = null;
      private Result currentLeft = null;
      private int rightIndex = 0;
      private boolean rightExhausted = false;
      private boolean finished = false;
      private boolean initialized = false;
      private Result pendingRight;
      /** The current left row with the right row under test, for the condition. Handed out when it holds. */
      private ResultInternal pair;
      /** Whether the buffer passed its budget: the right side is then streamed, and executed again for each left row. */
      private boolean overflowed = false;
      /** Whether the right side is streamed to the first left row, unbuffered: the planner knows the left side holds one row. */
      private boolean streamingFirstLeftRow = false;
      /** Whether that stream met a right row: none, and a later left row is crossed with nothing. */
      private boolean streamedARightRow = false;

      @Override
      public boolean hasNext() {
        ensureInitialized(context, nRecords);
        if (finished)
          return false;
        if (pendingRight != null)
          return true;
        return advance();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();

        final Result rightResult = pendingRight;
        pendingRight = null;
        if (condition != null) {
          final ResultInternal row = pair;
          pair = null;
          return row;
        }

        // Merge left and right properties into one result: the two sides bind disjoint variables, so none is overwritten
        final ResultInternal merged = ResultInternal.copyBindings(currentLeft, 2);
        ResultInternal.addBindings(rightResult, merged);
        return merged;
      }

      // Scans forward from the current (left, right) position for the next pair the filter accepts,
      // leaving it in pendingRight without merging it - a rejected pair never allocates a merged row.
      private boolean advance() {
        while (currentLeft != null) {
          Result candidate;
          while ((candidate = nextRight()) != null) {
            guard.check();
            if ((pairFilter == null || pairFilter.test(currentLeft, candidate)) && (condition == null || holds(candidate))) {
              pendingRight = candidate;
              return true;
            }
          }
          // An empty right side crosses to nothing, so there is no point walking the remaining left rows: nor one whose
          // compact rows were all found deleted since they were buffered.
          if (streamingFirstLeftRow ? !streamedARightRow : !overflowed && rightExhausted && rightBuffer.liveSize() == 0)
            break;
          if (leftResults != null && leftResults.hasNext()) {
            currentLeft = leftResults.next();
            pair = null;
            rightIndex = 0;
            if (streamingFirstLeftRow) {
              // A second left row the planner did not expect: the right side is executed again, and buffered from here on
              streamingFirstLeftRow = false;
              rightBuffer.clear();
              rightResults = openRight(context, nRecords);
            } else if (overflowed)
              // Nothing buffered to replay: the right side is read again for this left row
              rightResults = openRight(context, nRecords);
          } else
            currentLeft = null;
        }
        // Nothing more will be pulled from either side: release both cursors now rather than waiting
        // for a close() the consumer may never call. Same for the heap of the right rows (issue #8591).
        finish();
        return false;
      }

      /** The two sides bind disjoint names and every right row the same ones, so a pair that fails leaves its row to the next one. */
      private boolean holds(final Result candidate) {
        if (pair == null)
          pair = ResultInternal.copyBindings(currentLeft, 2);
        ResultInternal.addBindings(candidate, pair);
        return Boolean.TRUE.equals(condition.evaluateTernary(pair, context));
      }

      /**
       * Returns the next right row for the current left row, or null once the right side is exhausted.
       * <p>
       * Issue #7010: the right input used to be drained into a list in full before the first row was
       * emitted, so a LIMIT above this operator paid for the whole right side in scan work and in heap.
       * It is now pulled one row at a time and buffered as it goes - a consumer that stops early never
       * touches the rows it did not ask for, while the buffer is what replays the right side for the
       * second and later left rows.
       */
      private Result nextRight() {
        if (streamingFirstLeftRow) {
          // The row a right-first probe buffered comes first, then the rest of the right side, held nowhere
          while (rightIndex < rightBuffer.size()) {
            final Result buffered = rightBuffer.get(rightIndex++);
            if (buffered != null) {
              streamedARightRow = true;
              return buffered;
            }
          }
          if (rightResults != null && rightResults.hasNext()) {
            streamedARightRow = true;
            return rightResults.next();
          }
          closeRight();
          return null;
        }
        if (overflowed) {
          if (rightResults != null && rightResults.hasNext())
            return rightResults.next();
          closeRight();
          return null;
        }
        while (rightIndex < rightBuffer.size()) {
          // A compact buffer answers null for a row whose record was deleted since it was buffered
          final Result buffered = rightBuffer.get(rightIndex++);
          if (buffered != null)
            return buffered;
        }
        if (rightExhausted)
          return null;

        // No guard.check() here: advance() checks every candidate this returns, buffered or freshly pulled.
        if (rightResults != null && rightResults.hasNext()) {
          final Result row = rightResults.next();
          try {
            rightBuffer.add(row);
          } catch (final HeapLimitExceededException | QueryHeapBudgetExceededException e) {
            rightBuffer.clear();
            if (!reexecuteRightPastBudget)
              throw e;
            // Past the budget: the rows of the buffer were all paired with the current left row already, the rest of the right
            // side is streamed to it, and every later left row executes the right side again
            overflowed = true;
            return row;
          } catch (final RuntimeException e) {
            // Over a limit: the query fails, and the rows buffered so far give their heap back now
            rightBuffer.clear();
            throw e;
          }
          ++rightIndex;
          return row;
        }

        rightExhausted = true;
        // The right cursor has nothing left to give and the buffer replays it from here on.
        closeRight();
        return null;
      }

      /**
       * Issue #15455: the product is empty as soon as either side is, so its first row asks both sides for one, and the
       * order of the two questions decides what an empty side costs. Asked second, an empty side is found only after the
       * other side paid for its first row, which for a filtered scan can be the whole scan. Neither order is free in
       * every case, so the side the planner estimates cheaper is asked first: the work thrown away when the other side
       * turns out empty is then at most that cheaper side's. A side is opened only once it is needed, so a product whose
       * first side is empty never opens the other one. The right row is not drained, only the first one is buffered
       * (issue #7010), and it is the one the first left row crosses first anyway.
       */
      private void ensureInitialized(final CommandContext ctx, final int n) {
        // "finished" covers close(): a closed result set must never execute its children again, or a
        // close() before the first pull would open two cursors that nothing then closes.
        if (initialized || finished)
          return;
        initialized = true;

        rightBuffer = new RowBuffer(compactAfterRows > 0 ? ctx.getDatabase() : null,
            OperationHeapLimit.of(ctx, "Cartesian product"), compactAfterRows);

        if (rightFirst) {
          rightResults = openRight(ctx, n);
          if (nextRight() == null) {
            finish();
            return;
          }
          // The probed row stays in the buffer: the first left row crosses it first
          rightIndex = 0;
          // Unless the buffer could not hold even that row: the right side is then executed again for the first left row
          if (overflowed)
            closeRight();
        }

        leftResults = child.execute(ctx, n);
        if (!leftResults.hasNext()) {
          finish();
          return;
        }
        currentLeft = leftResults.next();
        streamingFirstLeftRow = oneLeftRow && reexecuteRightPastBudget;

        if (!rightFirst || overflowed)
          rightResults = openRight(ctx, n);
      }

      private void finish() {
        finished = true;
        closeChildren();
        rightBuffer.clear();
      }

      private void closeRight() {
        if (rightResults != null) {
          rightResults.close();
          rightResults = null;
        }
      }

      // Idempotent: a child is closed at most once, whether the release comes from exhaustion or from close().
      private void closeChildren() {
        closeRight();
        if (leftResults != null) {
          leftResults.close();
          leftResults = null;
        }
      }

      /**
       * Issue #7010: this was an empty method, so the close() chain stopped here and an index-backed
       * child kept its cursor open for as long as the plan was retained (see #5635).
       */
      @Override
      public void close() {
        finished = true;
        pendingRight = null;
        currentLeft = null;
        closeChildren();
        if (rightBuffer != null)
          rightBuffer.clear();
      }
    };
  }

  /**
   * Whether the first row asks the right side before the left one (issue #15455): the side estimated cheaper is asked
   * first, the right one on a tie because its first row is buffered for the first left row anyway. An estimate that is
   * not a number keeps the left-first order.
   */
  private boolean asksRightSideFirst() {
    return right.getEstimatedCost() <= child.getEstimatedCost();
  }

  @Override
  public String getOperatorType() {
    return "CartesianProduct";
  }

  @Override
  public String explain(final int depth) {
    final String indent = getIndent(depth);
    final StringBuilder sb = new StringBuilder();
    sb.append(indent).append("+ CartesianProduct");
    if (pairFilter != null)
      sb.append(" [RelationshipUniquenessFilter pushed into join]");
    if (compactAfterRows > 0)
      sb.append(" [compact buffer]");
    if (reexecuteRightPastBudget)
      sb.append(" [right side again per row past the buffer budget]");
    if (oneLeftRow && reexecuteRightPastBudget)
      sb.append(" [one input row]");
    if (keepRight)
      sb.append(" [right side kept for the next runs]");
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    if (child != null)
      sb.append(child.explain(depth + 1));
    sb.append(right.explain(depth + 1));
    return sb.toString();
  }

  /** The right-hand side; the left one is {@link #getChild()}. */
  public PhysicalOperator getRight() {
    return right;
  }

  @Override
  public List<PhysicalOperator> getInputs() {
    return Arrays.asList(getChild(), right);
  }
}
