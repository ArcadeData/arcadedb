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
package com.arcadedb.postgres;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;

/**
 * The heap one connection holds between and during its statements - prepared statements, portals, rows read ahead of the client,
 * the row being encoded - accounted to the budget the queries of every protocol share ({@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}).
 * <p>
 * One {@link QueryHeapTracker} serves the whole connection, so what it may hold unreserved is granted once and not once per
 * portal. Everything held is a {@link Charge}, given back by whoever lets it go; {@link #close()} gives back what is left when
 * the connection ends.
 * <p>
 * Not thread-safe: a connection is served by one thread. The one exception is the charge of the rows of a suspended portal, which the
 * thread that closes the portal gives back ({@link PostgresPortal#suspend}): it touches that charge and the tracker, which is
 * thread-safe, and nothing else of the session.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class PostgresSessionHeap implements AutoCloseable {
  /** What a charge collects before it reaches the tracker. */
  static final long FORWARD_BYTES = 64 * 1024;

  /** What a connection may hold past the budget in the statements that give memory back or end a block, see {@link Charge#addControl}. */
  static final long CONTROL_BYTES = 64 * 1024;

  private QueryHeapTracker tracker;
  // how much of CONTROL_BYTES is in use
  private long             control;

  /**
   * @param operation what holds the memory, as a refusal names it
   */
  Charge newCharge(final String operation) {
    return new Charge(operation);
  }

  /** The bytes the connection is charged now. */
  long getUsedBytes() {
    return tracker != null ? tracker.getUsedBytes() : 0L;
  }

  /** Gives back everything the connection was charged. Idempotent. */
  @Override
  public void close() {
    if (tracker != null)
      tracker.close();
  }

  /**
   * The other queries hold too much of the budget for what the connection holds. The statement may have run, and committed what it
   * wrote, before its answer was refused: it is not answered 40001, which drivers take as a request to run it again.
   */
  static final class NoRoomException extends QueryHeapBudgetExceededException {
    static final String SQLSTATE = "53200";

    NoRoomException(final String message) {
      super(message);
    }
  }

  /**
   * The bytes charged for one thing the connection holds. What several holders share (the answer of a prepared statement, held by
   * the portals bound from it too) is charged once: each holder calls {@link #retain()}, and the last {@link #release()} gives it back.
   */
  final class Charge implements AutoCloseable {
    private final String operation;
    // added and not charged yet
    private       long   pending;
    private       long   charged;
    // held past the budget
    private       long   uncharged;
    private       int    holders = 1;

    private Charge(final String operation) {
      this.operation = operation;
    }

    /**
     * Accounts {@code bytes} more, charged in batches: {@link #flush()} charges the last one.
     *
     * @throws NoRoomException            when the queries running now hold too much of the budget
     * @throws HeapLimitExceededException when the connection alone would hold more than the whole budget
     */
    void add(final long bytes) {
      pending += bytes;
      if (pending >= FORWARD_BYTES)
        flush();
    }

    /**
     * Charges {@code bytes} for a COMMIT, a ROLLBACK, a DISCARD, a DEALLOCATE: refusing one would keep the client from saving its
     * work or from giving back what fills the budget, so {@link #CONTROL_BYTES} of them are let through when there is no room.
     */
    void addControl(final long bytes) {
      try {
        add(bytes);
        flush();
      } catch (final HeapLimitExceededException | NoRoomException e) {
        if (control + bytes > CONTROL_BYTES)
          throw e;
        control += bytes;
        uncharged += bytes;
      }
    }

    /** What giving the bytes back would return to the budget, at most: a connection that holds little has reserved nothing. */
    long getReservedBytes() {
      return charged > 0 ? Math.min(charged, tracker.getReservedBytes()) : 0L;
    }

    /** Charges what was added since the last batch: what is held for longer than a statement is counted however small it is. */
    void flush() {
      final long bytes = pending;
      pending = 0L;
      if (bytes <= 0 || !QueryHeapBudget.isEnabled())
        return;
      if (tracker == null)
        tracker = new QueryHeapTracker();
      // a refused charge is not counted by the tracker, and what was charged before it stays to be given back
      try {
        tracker.charge(bytes, operation);
      } catch (final QueryHeapBudgetExceededException e) {
        throw new NoRoomException(e.getMessage());
      }
      charged += bytes;
    }

    /** One more holder of what this accounts for. */
    Charge retain() {
      ++holders;
      return this;
    }

    /** One holder less: the last one gives the bytes back. */
    void release() {
      if (--holders == 0)
        clear();
    }

    /** Gives the bytes back and starts over from nothing. */
    void clear() {
      pending = 0L;
      if (uncharged > 0) {
        control -= uncharged;
        uncharged = 0L;
      }
      if (charged > 0) {
        final long bytes = charged;
        charged = 0L;
        tracker.release(bytes);
      }
    }

    @Override
    public void close() {
      release();
    }
  }
}
