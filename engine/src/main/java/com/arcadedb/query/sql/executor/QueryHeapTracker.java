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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.utility.FileUtils;

import java.lang.ref.Cleaner;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * The heap the buffers of one query hold, and what it reserved for them from the {@link QueryHeapBudget} shared by
 * every query in the JVM (issue #8591). One tracker serves the whole query, sub-queries and parallel-scan workers
 * included: the root {@link BasicCommandContext} owns it and every context derived from that one hands out the same.
 * <p>
 * The operations of the query charge it through their {@link OperationHeapLimit}, and release what they charged when
 * their buffer goes: on close, when it is exhausted, or when the operation fails. The tracker reserves from the budget
 * in chunks - at least {@link #MIN_CHUNK_BYTES}, and a sixteenth of what it holds already, so a query that buffers
 * gigabytes touches the shared counter a few dozen times - and never for the first {@link #UNRESERVED_BYTES}, so a
 * query that buffers little never contends on it. It gives everything back the moment its buffers fit that allowance
 * again, which is where a query ends up once its operations are released.
 * <p>
 * An operation that is never released - a cursor the caller abandoned without closing it - cannot shrink the budget for
 * good: whatever the tracker still holds goes back to the budget when the garbage collector finds the query
 * unreachable, which is also the moment its buffers stop taking heap.
 * <p>
 * A reservation the budget has no room for closes the {@link SuspendedCursor}s that hold what it needs before it is refused.
 * <p>
 * Thread-safe: the workers of a parallel scan charge the tracker of the query they work for. Charges arrive in batches
 * (see {@link OperationHeapLimit}), so the monitor is taken once per several kilobytes buffered, not per row.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class QueryHeapTracker {
  /** What a query may buffer before it reserves anything from the budget. */
  public static final long UNRESERVED_BYTES = 256 * 1024;
  /** The smallest reservation a tracker takes from the budget. */
  public static final long MIN_CHUNK_BYTES  = 1024 * 1024;

  private static final Cleaner CLEANER = Cleaner.create(runnable -> {
    final Thread thread = new Thread(runnable, "ArcadeDB-QueryHeapBudget-Cleaner");
    thread.setDaemon(true);
    return thread;
  });

  private final Reservation       reservation;
  private       long              used;
  private       Cleaner.Cleanable cleanable;
  // What the variables of a script hold charged, so that a new value of one takes the place of the previous one
  private       Map<String, Long> variables;
  // The tracker of the transaction the query writes in, asked when the query reserves: null when it is not known
  private final Supplier<QueryHeapTracker> transaction;
  // What the other side of the same work holds: the transaction of this query, or the query that writes in this transaction. The
  // reservation and not its tracker, so that an abandoned query is still found unreachable
  private volatile Reservation    companion;
  private       MeasuredSizes     measuredSizes;
  // The list and map literals being built that are accounted, in the order they were started
  private       List<ExpressionHeapLimit> literals;

  /**
   * What the tracker holds reserved from the budget, kept apart from the tracker so the {@link Cleaner} can give it back
   * once the tracker is unreachable: an action that referenced the tracker would keep it reachable forever.
   */
  private static final class Reservation implements Runnable {
    private final    RunningQuery statement;
    private volatile long         bytes;

    private Reservation(final RunningQuery statement) {
      this.statement = statement;
    }

    @Override
    public void run() {
      final long reserved = bytes;
      bytes = 0L;
      if (reserved > 0)
        giveBack(reserved);
    }

    private void giveBack(final long released) {
      QueryHeapBudget.release(released);
      if (statement != null)
        statement.addReservedHeap(-released);
    }
  }

  public QueryHeapTracker() {
    this(null, null);
  }

  /**
   * @param statement   the statement whose buffers are tracked, which adds up what its trackers reserve; null for none
   * @param transaction answers the tracker of the transaction the calling thread writes in, or null. A query and its transaction are
   *                    one work: when the two together need more than the whole budget, no other query can make room for them
   */
  QueryHeapTracker(final RunningQuery statement, final Supplier<QueryHeapTracker> transaction) {
    this.reservation = new Reservation(statement);
    this.transaction = transaction;
  }

  /**
   * Accounts {@code bytes} more held by the query, reserving from the budget what the query's buffers need past the
   * unreserved allowance.
   *
   * @param operation the operation that asks, as the error names it
   *
   * @throws QueryHeapBudgetExceededException when the queries running now hold too much of the budget for this one to
   *                                          get what it needs: nothing is charged then
   * @throws CommandExecutionException        when the query alone needs more than the whole budget
   */
  public void charge(final long bytes, final String operation) {
    if (bytes <= 0)
      return;
    long missing = tryCharge(bytes);
    // WHAT THIS QUERY WAS CHARGED FOR TOO MUCH COMES BACK FIRST, BEFORE ANY CURSOR OF ANOTHER CLIENT IS CLOSED
    if (missing > 0 && recountLiterals())
      missing = tryCharge(bytes);
    // TRIED AGAIN ONLY WHEN THERE WAS ROOM A MOMENT AGO: ANOTHER QUERY MAY HAVE TAKEN IT, AND EVERY CURSOR CLOSED IS ONE LESS TO CLOSE
    while (missing > 0) {
      final long limit = QueryHeapBudget.getLimitBytes();
      final long reserved = reservation.bytes;
      // OUTSIDE THE MONITOR: A CURSOR THAT IS CLOSED TO MAKE ROOM GIVES BACK ITS OWN RESERVATION, AND CLOSING IT TAKES A WHILE
      if (heldByTheSameWork(reserved) + missing > limit || !SuspendedCursor.reclaim(missing)) {
        QueryHeapBudget.refused();
        throw refusal(missing, reserved, limit, operation);
      }
      missing = tryCharge(bytes);
    }
  }

  /** Charges {@code bytes}, or charges nothing and answers how many bytes the budget has no room for. */
  private synchronized long tryCharge(final long bytes) {
    final long missing = used + bytes - UNRESERVED_BYTES - reservation.bytes;
    if (missing > 0 && !reserve(missing))
      return missing;
    used += bytes;
    return 0L;
  }

  /** A list or map literal starts to be accounted: until {@link #literalEnded}, it is counted again before a charge is refused. */
  synchronized void literalStarted(final ExpressionHeapLimit literal) {
    if (literals == null)
      literals = new ArrayList<>();
    literals.add(literal);
  }

  // Identity on purpose: the very same object was started
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  synchronized void literalEnded(final ExpressionHeapLimit literal) {
    // The last one started is the first to end, but for the ones of other threads
    for (int i = literals == null ? -1 : literals.size() - 1; i >= 0; i--)
      if (literals.get(i) == literal) {
        literals.remove(i);
        return;
      }
  }

  /** Gives back what the literals this thread is building were charged beyond what they hold, see {@link ExpressionHeapLimit#recount}. */
  synchronized boolean recountLiterals() {
    return literals != null && !literals.isEmpty() && ExpressionHeapLimit.recount(literals);
  }

  /**
   * Charges the {@code bytes} the variable {@code name} holds now, in place of what it held before. By name alone: a block run in
   * a loop assigns it in a new context at every turn.
   */
  public synchronized void holdVariable(final String name, final long bytes) {
    final long previous = variables == null ? 0L : variables.getOrDefault(name, 0L);
    if (bytes == previous)
      return;
    if (bytes > previous)
      charge(bytes - previous, "LET");
    else
      release(previous - bytes);
    if (variables == null)
      variables = new HashMap<>();
    variables.put(name, bytes);
  }

  /** The sizes of the large containers the query measured last, for the values of a row that may hold one the previous row held too. */
  synchronized MeasuredSizes measuredSizes() {
    if (measuredSizes == null)
      measuredSizes = new MeasuredSizes();
    return measuredSizes;
  }

  /** The estimated heap {@code value} takes, see {@link HeapEstimator#estimate}: a large part another value held too is not walked again. */
  public long sizeOf(final Object value) {
    return HeapEstimator.isSmallScalar(value) ? HeapEstimator.estimate(value) : measuredSizes().sizeOf(value);
  }

  /** Gives back what the variables hold charged: their script is over. */
  public synchronized void releaseVariables() {
    if (variables == null)
      return;
    long bytes = 0L;
    for (final long held : variables.values())
      bytes += held;
    variables = null;
    release(bytes);
  }

  /** Accounts {@code bytes} the query no longer holds, and gives back to the budget what it does not need anymore. */
  public synchronized void release(final long bytes) {
    if (bytes <= 0)
      return;
    used = Math.max(0L, used - bytes);

    final long reserved = reservation.bytes;
    if (reserved == 0)
      return;
    final long needed = Math.max(0L, used - UNRESERVED_BYTES);
    // ALL OF IT GOES BACK ONCE THE BUFFERS FIT THE ALLOWANCE AGAIN, WHICH IS WHERE A FINISHED QUERY ENDS UP: IT MUST NOT
    // SIT ON A CHUNK UNTIL THE GARBAGE COLLECTOR FINDS IT. WHILE IT STILL HOLDS MORE, UP TO TWO CHUNKS OF SURPLUS STAY,
    // SO A BUFFER THAT SHRINKS AND GROWS AGAIN (A TOP-N SORT) DOES NOT PAY A ROUND TRIP TO THE SHARED COUNTER EACH TIME
    final long giveBack = needed == 0 ? reserved : reserved - needed - MIN_CHUNK_BYTES;
    if (needed == 0 || giveBack >= MIN_CHUNK_BYTES) {
      reservation.bytes = reserved - giveBack;
      reservation.giveBack(giveBack);
    }
  }

  /**
   * Gives everything back to the budget: the query holds no buffer anymore. The engine does not need to call it - every
   * operation releases its own share when its buffer goes, and the {@link Cleaner} takes back what an abandoned query
   * held - so it is for an embedder or a test that owns a tracker directly.
   */
  public synchronized void close() {
    used = 0L;
    final long reserved = reservation.bytes;
    if (reserved > 0) {
      reservation.bytes = 0L;
      reservation.giveBack(reserved);
    }
  }

  /** The estimated bytes the buffers of the query hold. */
  public synchronized long getUsedBytes() {
    return used;
  }

  /** The bytes the query holds reserved from the budget. */
  public long getReservedBytes() {
    return reservation.bytes;
  }

  private boolean reserve(final long missing) {
    final long limit = QueryHeapBudget.getLimitBytes();
    final long reserved = reservation.bytes;
    final QueryHeapTracker writes = transaction != null ? transaction.get() : null;
    if (writes != null) {
      companion = writes.reservation;
      writes.companion = reservation;
    }
    final long chunk = Math.max(missing, Math.max(MIN_CHUNK_BYTES, reserved >> 4));
    long granted = chunk;
    if (!QueryHeapBudget.tryReserve(chunk, limit)) {
      // THE CHUNK IS ONLY A WAY TO TOUCH THE SHARED COUNTER LESS OFTEN: WHAT THE BUFFERS REALLY NEED MAY STILL FIT
      granted = missing;
      if (missing == chunk || !QueryHeapBudget.tryReserve(missing, limit))
        return false;
    }
    reservation.bytes = reserved + granted;
    if (reservation.statement != null)
      reservation.statement.addReservedHeap(granted);
    if (cleanable == null)
      cleanable = CLEANER.register(this, reservation);
    return true;
  }

  /** What this tracker holds, {@code reserved}, with what its transaction, or the query that writes in it, holds. */
  private long heldByTheSameWork(final long reserved) {
    final Reservation other = companion;
    return other != null ? reserved + other.bytes : reserved;
  }

  private CommandExecutionException refusal(final long missing, final long reserved, final long limit, final String operation) {
    final String setting = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey();
    if (heldByTheSameWork(reserved) + missing > limit)
      // NOTHING THE OTHER QUERIES RELEASE CAN MAKE ROOM FOR THIS ONE: RETRYING IT IS POINTLESS. A LIMIT OF THE HEAP THE QUERY MAY
      // HOLD, AS THE ELEMENT CAP IS, SO NO CALLER READS IT AS AN ORDINARY FAILURE OF WHAT IT RAN (OPTIONAL CALL, #10160)
      return new HeapLimitExceededException(
          "Query heap budget exceeded: the in-heap " + operation + " needs " + FileUtils.getSizeAsString(missing)
              + " more, and its query, with what its transaction holds, would take more than the whole budget of " + FileUtils.getSizeAsString(limit)
              + " the buffers of all the running queries share. Reduce what the query buffers in heap (a LIMIT, a more "
              + "selective filter, an index on the ORDER BY) or set " + setting + " to increase the budget");

    return new QueryHeapBudgetExceededException(
        "Query heap budget exceeded: the in-heap " + operation + " needs " + FileUtils.getSizeAsString(missing)
            + " more, but the queries running now already hold " + FileUtils.getSizeAsString(QueryHeapBudget.getReservedBytes())
            + " of the " + FileUtils.getSizeAsString(limit) + " budget their buffers share. Retry once they complete, or set "
            + setting + " to increase the budget");
  }
}
