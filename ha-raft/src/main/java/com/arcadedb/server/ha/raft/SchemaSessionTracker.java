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
package com.arcadedb.server.ha.raft;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * The outermost schema sessions of one database whose change is in this node's schema and whose outcome is not settled yet
 * (issue #14576). A session takes a ticket when its callback begins ({@link #begin}) and settles it once its outcome is known
 * ({@link #end}), after the quarantine it may earn. A DDL statement that returns while sessions are in flight waits only for the
 * tickets issued before it returned ({@link #awaitSettled}), signalled by the sessions that end, so a stream of later sessions
 * cannot keep it waiting.
 * <p>
 * The three counters a request reads are volatile and written under the monitor, so a request with nothing in flight pays two
 * volatile reads and takes no lock. Tickets are kept in a primitive array in issue order: they are issued in increasing order
 * and removed in any order, so the first one is always the oldest. At most a couple of sessions overlap (a session is exclusive
 * per database until it releases the recording session, and the next one may begin before the previous one has settled), so the
 * array stays tiny and its linear removal is cheaper than any structure.
 * <p>
 * A session can also end with its outcome still unknown (issue #15257): its publishing entry was dispatched and timed out, so the
 * change it made here stays in the schema while nothing knows yet whether the log will hold it. Such a session leaves its
 * publication behind ({@link #leaveUnsettled}), and the publication stays here until the log tells which way it went
 * ({@link #settle}). A DDL statement on the leader waits for those too ({@link #awaitPublicationsSettled}), so it is not answered
 * from a change the cluster may never hold. Their count is one more volatile read for a request, and nothing else.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class SchemaSessionTracker {
  private final Object   monitor = new Object();
  /** The tickets in flight, oldest first, in {@code [0, count)}. Guarded by {@link #monitor}. */
  private       long[]   tickets = new long[4];
  private       int      count;
  /** The last ticket issued: the horizon a statement that returns now waits up to. */
  private volatile long  lastTicket;
  /** The number of tickets in flight, readable without the monitor. */
  private volatile int   inFlight;
  /** The sessions that ended without publishing their change: refused, failed, or timed out once dispatched. */
  private volatile long  endedUnpublished;
  /**
   * The publications of the sessions that ended with their entry dispatched and its outcome unknown (issue #15257), compared by
   * identity. Guarded by {@link #monitor}, and almost always empty.
   */
  private final List<Object> unsettled = new ArrayList<>(1);
  /** The size of {@link #unsettled}, readable without the monitor. */
  private volatile int   unsettledCount;

  /** Tickets a session whose callback is about to change the schema. Paired with {@link #end}. */
  long begin() {
    synchronized (monitor) {
      final long ticket = lastTicket + 1;
      if (count == tickets.length)
        tickets = Arrays.copyOf(tickets, count * 2);
      tickets[count++] = ticket;
      lastTicket = ticket;
      inFlight = count;
      return ticket;
    }
  }

  /**
   * Settles a session ticketed by {@link #begin} and wakes its waiters. A session that did not publish is counted in
   * {@link #endedUnpublished()} before its ticket goes, so a waiter it wakes finds the count moved.
   */
  void end(final long ticket, final boolean published) {
    synchronized (monitor) {
      if (!published)
        endedUnpublished = endedUnpublished + 1;
      for (int i = 0; i < count; i++)
        if (tickets[i] == ticket) {
          System.arraycopy(tickets, i + 1, tickets, i, count - i - 1);
          --count;
          break;
        }
      inFlight = count;
      monitor.notifyAll();
    }
  }

  /**
   * Records the publication of a session whose entry was dispatched and whose outcome is not known yet (issue #15257). Called
   * before the session's ticket {@link #end ends}, so no statement finds the session settled and the publication not recorded.
   */
  void leaveUnsettled(final Object publication) {
    synchronized (monitor) {
      unsettled.add(publication);
      unsettledCount = unsettled.size();
    }
  }

  /**
   * Removes a publication {@link #leaveUnsettled} recorded, once the log told what became of it, and wakes the statements waiting
   * for it. Whatever its outcome earned (a quarantine) is on record by then.
   *
   * @return {@code false} when the publication was not, or no longer, recorded
   */
  boolean settle(final Object publication) {
    synchronized (monitor) {
      for (int i = 0; i < unsettled.size(); i++)
        if (unsettled.get(i) == publication) {
          unsettled.remove(i);
          unsettledCount = unsettled.size();
          monitor.notifyAll();
          return true;
        }
      return false;
    }
  }

  /** The publications whose outcome is not known yet (issue #15257). */
  int unsettledPublications() {
    return unsettledCount;
  }

  /** A copy of the publications whose outcome is not known yet, oldest first. */
  List<Object> unsettledPublicationList() {
    synchronized (monitor) {
      return new ArrayList<>(unsettled);
    }
  }

  /**
   * Waits until no publication {@link #leaveUnsettled} recorded is still unsettled, at most {@code timeoutMs}. Every publication
   * counts, those recorded during the wait included: until they settle, a statement cannot tell what the schema it would be judged
   * against will be.
   *
   * @return {@code true} when none is left, {@code false} when the wait gave up or was interrupted (the interrupt flag is then set
   * again)
   */
  boolean awaitPublicationsSettled(final long timeoutMs) {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    synchronized (monitor) {
      while (!unsettled.isEmpty()) {
        final long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        if (remainingMs <= 0)
          return false;
        try {
          monitor.wait(remainingMs);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      return true;
    }
  }

  /** The tickets in flight. */
  int inFlight() {
    return inFlight;
  }

  /** The last ticket issued, zero before the first one. */
  long horizon() {
    return lastTicket;
  }

  /** The sessions that ended without publishing, since this tracker was created. Only its changes mean something. */
  long endedUnpublished() {
    return endedUnpublished;
  }

  /**
   * Waits until no ticket up to {@code horizon} is in flight, at most {@code timeoutMs}.
   *
   * @return {@code true} when every ticket up to the horizon has settled, {@code false} when the wait gave up or was interrupted
   * (the interrupt flag is then set again)
   */
  boolean awaitSettled(final long horizon, final long timeoutMs) {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    synchronized (monitor) {
      while (count > 0 && tickets[0] <= horizon) {
        final long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        if (remainingMs <= 0)
          return false;
        try {
          monitor.wait(remainingMs);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      return true;
    }
  }
}
