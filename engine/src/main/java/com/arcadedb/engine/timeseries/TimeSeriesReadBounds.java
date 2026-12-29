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

import java.util.ArrayList;
import java.util.List;

/**
 * What one read of a TimeSeries type is held to: the heap its rows and buckets take, the instant it has to end at, and how many rows
 * the groups of its user let it answer. The engine only needs to know that much: which query the heap is charged to, and where the
 * deadline comes from, is up to the subclass the query layer passes in.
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
public abstract class TimeSeriesReadBounds implements AutoCloseable {
  /** What a reference to a row takes in the list that holds it. */
  static final int REFERENCE_BYTES = 8;
  /** What an entry of a hash map takes beside its key and its value. */
  static final int MAP_ENTRY_BYTES = 48;

  private final long          rowLimit;
  private final List<Account> accounts = new ArrayList<>(4);

  /** Where one account charges the heap it holds. Used by one thread at a time. */
  protected interface Heap {
    /** {@code bytes} more held: refused when there is no room for them, and then not counted. */
    void charge(long bytes);

    /** Charges the size of one more element held, which may be worked out from a sample of them, and {@code overheadBytes} around it. */
    void chargeElement(Object element, int overheadBytes);

    /** The estimated size of {@code value}, which is not charged. */
    long sizeOf(Object value);

    long getChargedBytes();

    /** Gives {@code bytes} back, at most what is charged. */
    void release(long bytes);
  }

  /** @param rowLimit the most rows the current user's groups let one answer carry, negative for no limit */
  protected TimeSeriesReadBounds(final long rowLimit) {
    this.rowLimit = rowLimit;
  }

  /** A heap for one more account, with nothing charged. */
  protected abstract Heap newHeap();

  /** Ends the read when its time is over or its statement was terminated. */
  public abstract void check();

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

  /** The account of one thread, for something held until these bounds are closed or the account is released. */
  public synchronized Account open() {
    final Account account = openScoped();
    accounts.add(account);
    return account;
  }

  /** Like {@link #open()} for something that does not outlive the calling method, which releases the account in a {@code finally}. */
  Account openScoped() {
    return new Account(this, newHeap());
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

    private final TimeSeriesReadBounds bounds;
    private final Heap                 heap;
    private       long                 rows;
    private       int                  work;

    private Account(final TimeSeriesReadBounds bounds, final Heap heap) {
      this.bounds = bounds;
      this.heap = heap;
    }

    /** One more row held: refused when the heap budget has no room for it. */
    public void add(final Object[] row) {
      heap.chargeElement(row, REFERENCE_BYTES);
      ++rows;
    }

    /** One more {@code element} the read keeps in a map of its own, a series it answers for one. */
    public void hold(final Object element) {
      heap.chargeElement(element, MAP_ENTRY_BYTES);
    }

    /** {@code added} is held in place of {@code removed}, a row held already: refused when it is larger and there is no room for it. */
    public void replace(final Object[] removed, final Object[] added) {
      final long more = heap.sizeOf(added) - heap.sizeOf(removed);
      if (more > 0)
        heap.charge(more);
      else
        heap.release(-more);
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

    /** {@code value} and {@code overheadBytes} around it more held, the size of the value being always estimated. */
    void chargeValue(final Object value, final int overheadBytes) {
      heap.charge(overheadBytes + heap.sizeOf(value));
    }

    void check() {
      bounds.check();
    }

    /** Counts {@code units} of work, and checks whether the read has to end once enough of it went by. */
    public void tick(final int units) {
      work += units;
      if (work >= CHECK_EVERY) {
        work = 0;
        bounds.check();
      }
    }

    /** Gives back everything charged to this account, which stays usable. */
    void release() {
      heap.release(heap.getChargedBytes());
      rows = 0L;
    }
  }
}
