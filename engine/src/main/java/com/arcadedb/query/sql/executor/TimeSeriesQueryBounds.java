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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.timeseries.TimeSeriesReadBounds;

/**
 * The {@link TimeSeriesReadBounds} of a read made for a query: the heap is charged to the budget the running queries share
 * ({@code arcadedb.queryMaxHeapRAM}) through the tracker of the query, and the read ends at the deadline of its command.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class TimeSeriesQueryBounds extends TimeSeriesReadBounds {
  private static final String             OPERATION = "time series read";
  private static final ThreadLocal<int[]> INTERNAL  = ThreadLocal.withInitial(() -> new int[1]);

  private final CommandContext   context;
  private final QueryHeapTracker tracker;
  private final WorkGuard        guard;

  private TimeSeriesQueryBounds(final CommandContext context, final long rowLimit) {
    super(rowLimit);
    this.context = context;
    this.tracker = QueryHeapBudget.isEnabled() ? context.getQueryHeapTracker() : null;
    this.guard = WorkGuard.forCommandDeadline(context);
  }

  /**
   * The bounds of a read a wire protocol asks the engine for directly, with no statement around it: a query of its own for the heap
   * budget, ended by the {@code readTimeout} of the current user's groups, which starts now, and answering at most their
   * {@code resultSetLimit}. As in SQL and openCypher, a timeout that is not positive adds no bound.
   */
  public static TimeSeriesQueryBounds forCurrentUser(final DatabaseInternal database) {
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

    return new TimeSeriesQueryBounds(context, database.getResultSetLimit());
  }

  /**
   * The bounds of a read that is a part of a statement: its heap is charged to the query of {@code context} and it ends with the
   * command. The statement caps the rows it answers on its own.
   *
   * @return {@code null} inside {@link #enterInternal()}
   */
  public static TimeSeriesQueryBounds forCommand(final CommandContext context) {
    return INTERNAL.get()[0] > 0 ? null : new TimeSeriesQueryBounds(context, -1L);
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

  @Override
  public void check() {
    guard.check();
  }

  @Override
  protected Heap newHeap() {
    return new QueryHeap(OperationHeapLimit.ofBytes(tracker, OPERATION));
  }

  private record QueryHeap(OperationHeapLimit limit) implements Heap {
    @Override
    public void charge(final long bytes) {
      limit.charge(bytes);
    }

    @Override
    public void chargeElement(final Object element, final int overheadBytes) {
      limit.chargeElement(element, overheadBytes);
    }

    @Override
    public long sizeOf(final Object value) {
      return HeapEstimator.estimate(value);
    }

    @Override
    public long getChargedBytes() {
      return limit.getChargedBytes();
    }

    @Override
    public void release(final long bytes) {
      limit.release(bytes);
    }
  }
}
