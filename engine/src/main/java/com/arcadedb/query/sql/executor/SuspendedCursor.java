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

import com.arcadedb.log.LogManager;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;

/**
 * A result a remote client reads over several messages, while it waits for the next one: a Postgres portal, a Bolt stream, a MongoDB
 * cursor. No statement is running meanwhile, but the rows its buffers hold (an ORDER BY, the keys of a DISTINCT) stay reserved from
 * the {@link QueryHeapBudget} the running queries share.
 * <p>
 * <b>The room goes to the queries that run.</b> Before a reservation is refused for lack of room, {@link #reclaim(long)} closes the
 * suspended cursors that hold some, the one idle for the longest first, and no more of them than the reservation needs. While there
 * is room a cursor stays open however long its client takes. The next fetch of a cursor closed this way fails with an error that says
 * so.
 * <p>
 * <b>Who may touch what.</b> The resources of a cursor belong to the thread that serves it, except between {@link #suspend} and
 * {@link #resume()}: whoever moves the cursor out of that state first owns them from then on. A thread that gets {@code false} from
 * {@link #resume()} must not touch them any more, another one closed them or is closing them. Nobody waits for anybody here, so a
 * cursor can be closed whatever locks the closing thread holds.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public abstract class SuspendedCursor {
  private enum State {IN_USE, SUSPENDED, RECLAIMED, TERMINATED}

  /** How long a reservation waits for another one that is closing cursors: bounded, as it may hold what closing one of them needs. */
  private static final long RECLAIM_WAIT_MS = 1_000L;

  private static final Set<SuspendedCursor> SUSPENDED    = ConcurrentHashMap.newKeySet();
  // ONE THREAD CLOSES AT A TIME: TWO RESERVATIONS REFUSED TOGETHER WOULD EACH CLOSE WHAT IS ENOUGH FOR BOTH
  private static final ReentrantLock        RECLAIM_LOCK = new ReentrantLock();

  private final    AtomicReference<State> state = new AtomicReference<>(State.IN_USE);
  private volatile long                   suspendedAtNanos;
  private volatile Thread                 connection;

  /** What the cursor holds reserved from the budget. Called by any thread, at any time. */
  protected abstract long getReservedBytes();

  /**
   * Closes the cursor and lets go of its rows. Called at most once, on a thread that is not the one serving the cursor.
   *
   * @param terminated whether its statement was asked to stop, rather than its room needed by another query
   */
  protected abstract void closeResources(boolean terminated);

  /**
   * The client was answered and the cursor waits for its next message. Does nothing on a cursor that was closed.
   *
   * @param connection the thread that serves the connection the cursor belongs to, {@code null} when any thread may. What that thread
   *                   runs does not close the cursor: the cursors a client keeps open are its own to close
   */
  public final void suspend(final Thread connection) {
    this.connection = connection;
    suspendedAtNanos = System.nanoTime();
    SUSPENDED.add(this);
    if (!state.compareAndSet(State.IN_USE, State.SUSPENDED))
      SUSPENDED.remove(this);
  }

  /**
   * Takes the cursor back, to read it on or to close it.
   *
   * @return {@code false} when it was closed meanwhile: its resources must not be touched
   */
  public final boolean resume() {
    if (state.compareAndSet(State.SUSPENDED, State.IN_USE)) {
      SUSPENDED.remove(this);
      return true;
    }
    return state.get() == State.IN_USE;
  }

  /** Closes the cursor if it is suspended, because its statement was asked to stop. */
  public final void terminate() {
    close(State.TERMINATED);
  }

  /** Whether the cursor was closed by {@link #terminate()}. */
  public final boolean isTerminated() {
    return state.get() == State.TERMINATED;
  }

  private boolean close(final State reason) {
    if (!state.compareAndSet(State.SUSPENDED, reason))
      return false;
    SUSPENDED.remove(this);
    try {
      closeResources(reason == State.TERMINATED);
    } catch (final RuntimeException | Error e) {
      // THE CALLER IS ANOTHER QUERY: WHAT FAILS HERE IS NOT ITS FAILURE
      LogManager.instance().log(this, Level.WARNING, "Error on closing a suspended cursor", e);
    }
    return true;
  }

  /**
   * Closes suspended cursors until {@code bytes} of the budget are available, the one idle for the longest first. Closes none when
   * all of them together would not be enough.
   *
   * @return whether {@code bytes} are available now. The caller reserves them on its own, and may find them taken
   */
  static boolean reclaim(final long bytes) {
    // CLOSING A CURSOR RESERVES NOTHING, SO THIS IS NEVER ENTERED TWICE BY A THREAD: CHECKED ALL THE SAME
    if (SUSPENDED.isEmpty() || RECLAIM_LOCK.isHeldByCurrentThread())
      return false;
    try {
      if (!RECLAIM_LOCK.tryLock(RECLAIM_WAIT_MS, TimeUnit.MILLISECONDS))
        return false;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
    try {
      if (QueryHeapBudget.getAvailableBytes() >= bytes)
        return true;
      // Less than nothing when the budget was made smaller than what is reserved: that has to be given back first
      long reclaimable = QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes();

      final Thread current = Thread.currentThread();
      final List<Candidate> candidates = new ArrayList<>();
      for (final SuspendedCursor cursor : SUSPENDED) {
        final long reserved = current.equals(cursor.connection) ? 0L : cursor.getReservedBytes();
        if (reserved > 0) {
          candidates.add(new Candidate(cursor, cursor.suspendedAtNanos));
          reclaimable += reserved;
        }
      }
      if (reclaimable < bytes)
        return false;

      candidates.sort((a, b) -> Long.signum(a.suspendedAtNanos - b.suspendedAtNanos));
      for (final Candidate candidate : candidates) {
        // Asked before each one: another query can have ended meanwhile
        if (QueryHeapBudget.getAvailableBytes() >= bytes)
          return true;
        candidate.cursor.close(State.RECLAIMED);
      }
      return QueryHeapBudget.getAvailableBytes() >= bytes;
    } finally {
      RECLAIM_LOCK.unlock();
    }
  }

  /** A cursor and the time it was suspended at, read once: it may be read on and suspended again while the others are sorted. */
  private record Candidate(SuspendedCursor cursor, long suspendedAtNanos) {
  }
}
