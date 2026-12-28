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
package com.arcadedb.engine.timeseries;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.List;

/**
 * What one read of a TimeSeries type is held to: the heap its rows and buckets take, charged to the budget the running queries share
 * ({@code arcadedb.queryMaxHeapRAM}), the instant it has to end at, and how many rows the groups of its user let it answer.
 * <p>
 * The engine reads take one as an optional last argument. {@code null} means a read nothing is charged for and nothing stops, which is
 * what the internal readers pass: compaction, retention, the checks and the export.
 * <p>
 * The caller owns it and closes it once it has let go of the rows or of the buckets, which gives back everything still charged. A read
 * that fails half way needs nothing more than that. The bounds are shared by the threads of one read; each thread accounts for what it
 * holds through an {@link Account} of its own.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class TimeSeriesReadBounds implements AutoCloseable {
  private static final String             OPERATION = "time series read";
  private static final ThreadLocal<int[]> INTERNAL  = ThreadLocal.withInitial(() -> new int[1]);

  private final CommandContext   context;
  private final QueryHeapTracker tracker;
  private final WorkGuard        guard;
  private final long             rowLimit;
  private final List<Account>    accounts = new ArrayList<>(4);

  private TimeSeriesReadBounds(final CommandContext context, final long rowLimit) {
    this.context = context;
    this.tracker = QueryHeapBudget.isEnabled() ? context.getQueryHeapTracker() : null;
    this.guard = WorkGuard.forCommandDeadline(context);
    this.rowLimit = rowLimit;
  }

  /**
   * The bounds of a read a wire protocol asks the engine for directly, with no statement around it: a query of its own for the heap
   * budget, ended by the {@code readTimeout} of the current user's groups, which starts now, and answering at most their
   * {@code resultSetLimit}. As in SQL and openCypher, a timeout that is not positive adds no bound.
   */
  public static TimeSeriesReadBounds forCurrentUser(final DatabaseInternal database) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    final long readTimeout = database.getReadTimeout();
    if (readTimeout > 0) {
      // Saturating, and one below Long.MAX_VALUE, which stands for "no deadline at all"
      final long now = System.currentTimeMillis();
      context.setCommandDeadline(readTimeout > Long.MAX_VALUE - 1 - now ? Long.MAX_VALUE - 1 : now + readTimeout,
          "group readTimeout of " + readTimeout + "ms");
    } else
      context.setCommandDeadline(Long.MAX_VALUE, "timeout");

    return new TimeSeriesReadBounds(context, database.getResultSetLimit());
  }

  /**
   * The bounds of a read that is a part of a statement: its heap is charged to the query of {@code context} and it ends with the
   * command. The statement caps the rows it answers on its own.
   *
   * @return {@code null} inside {@link #enterInternal()}
   */
  public static TimeSeriesReadBounds forCommand(final CommandContext context) {
    return INTERNAL.get()[0] > 0 ? null : new TimeSeriesReadBounds(context, -1L);
  }

  /**
   * From here to {@link #exitInternal()}, the statements this thread runs read the TimeSeries types for the engine's own upkeep (the
   * refresh of a continuous aggregate), so {@link #forCommand} bounds none of them.
   */
  public static void enterInternal() {
    ++INTERNAL.get()[0];
  }

  public static void exitInternal() {
    --INTERNAL.get()[0];
  }

  /** The context the read is accounted in, for what else the same request holds in memory. */
  public CommandContext getContext() {
    return context;
  }

  /**
   * The most rows the current user's groups let one answer carry, {@code -1} for no limit; {@code 0} answers none.
   */
  public long getRowLimit() {
    return rowLimit;
  }

  /**
   * {@code requested}, lowered to {@link #getRowLimit()} when that is tighter.
   *
   * @param requested the most rows the caller asked for, not positive for no limit
   *
   * @return the most rows to answer, {@code -1} for no limit; {@code 0} answers none
   */
  public int tighterRowLimit(final int requested) {
    if (rowLimit < 0 || (requested > 0 && requested <= rowLimit))
      return requested > 0 ? requested : -1;
    return (int) Math.min(rowLimit, Integer.MAX_VALUE);
  }

  /**
   * The {@code limit} earliest of {@code bucketTimestamps}, which is returned as it is when it holds no more than that.
   *
   * @param limit negative for no limit
   */
  public static List<Long> earliest(final List<Long> bucketTimestamps, final long limit) {
    if (limit < 0 || bucketTimestamps.size() <= limit)
      return bucketTimestamps;
    // A copy: the list is the result's own, and it is in timestamp order only when the buckets were laid out as an array
    final List<Long> sorted = new ArrayList<>(bucketTimestamps);
    sorted.sort(null);
    return sorted.subList(0, (int) limit);
  }

  /** Ends the read when its time is over or its statement was terminated. */
  public void check() {
    guard.check();
  }

  /** The account of one thread, for something held until these bounds are closed or the account is released. */
  public synchronized Account open() {
    final Account account = openScoped();
    accounts.add(account);
    return account;
  }

  /** Like {@link #open()} for something that does not outlive the calling method, which releases the account in a {@code finally}. */
  Account openScoped() {
    return new Account(OperationHeapLimit.ofBytes(tracker, OPERATION), guard);
  }

  /** Gives back everything still charged. Idempotent; called once every thread of the read is done. */
  @Override
  public synchronized void close() {
    for (final Account account : accounts)
      account.release();
    accounts.clear();
  }

  /** What one thread of a read holds, and how much it has done since it last looked at the clock. Not thread safe. */
  public static final class Account {
    /** How many units of work go by between two checks. */
    private static final int CHECK_EVERY = 1024;

    private final OperationHeapLimit heap;
    private final WorkGuard          guard;
    private       long               rows;
    private       int                work;

    private Account(final OperationHeapLimit heap, final WorkGuard guard) {
      this.heap = heap;
      this.guard = guard;
    }

    /** One more row held: refused when the heap budget has no room for it. */
    public void add(final Object[] row) {
      heap.chargeElement(row, HeapEstimator.REFERENCE_BYTES);
      ++rows;
    }

    /** One more {@code element} the read keeps in a map of its own, a series it answers for one. */
    public void hold(final Object element) {
      heap.chargeElement(element, HeapEstimator.HASH_ENTRY_BYTES);
    }

    /** {@code count} of the rows held were let go of: the share they had of what the rows are charged is given back. */
    void drop(final int count) {
      if (count <= 0 || rows <= 0)
        return;
      if (count >= rows) {
        release();
        return;
      }
      heap.release((long) (heap.getChargedBytes() * ((double) count / rows)));
      rows -= count;
    }

    /** {@code bytes} more held: refused when the heap budget has no room for them. */
    void charge(final long bytes) {
      heap.charge(bytes);
    }

    void check() {
      guard.check();
    }

    /** Counts {@code units} of work, and checks whether the read has to end once enough of it went by. */
    public void tick(final int units) {
      work += units;
      if (work >= CHECK_EVERY) {
        work = 0;
        guard.check();
      }
    }

    /** Gives back everything charged to this account, which stays usable. */
    void release() {
      heap.release();
      rows = 0L;
    }
  }
}
