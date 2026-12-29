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
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The results that wait for their client give the heap budget back to the queries that run: only when a reservation has no room, the
 * one idle for the longest first, and no more of them than needed.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Timeout(value = 2, unit = TimeUnit.MINUTES)
class SuspendedCursorTest {
  private static final long MB = 1024 * 1024;

  /** A thread that serves other connections than the ones of the test. */
  private static final Thread CONNECTION = new Thread(() -> {
  });

  private final List<HeldRows>     cursors = new ArrayList<>();
  private final QueryAdmissionGate gate    = new QueryAdmissionGate();

  /** A cursor whose rows hold {@code megabytes} of the budget. */
  private static final class HeldRows extends SuspendedCursor {
    private final QueryHeapTracker tracker = new QueryHeapTracker();
    private final AtomicInteger    closes  = new AtomicInteger();

    private HeldRows(final long megabytes) {
      if (megabytes > 0)
        tracker.charge(QueryHeapTracker.UNRESERVED_BYTES + megabytes * MB, "rows");
    }

    @Override
    protected long getReservedBytes() {
      return tracker.getReservedBytes();
    }

    @Override
    protected void closeResources(final boolean terminated) {
      closes.incrementAndGet();
      tracker.close();
    }
  }

  @BeforeEach
  void limitTheBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1024L);
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(10L);
  }

  @AfterEach
  void releaseEverything() {
    for (final HeldRows cursor : cursors) {
      cursor.resume();
      cursor.tracker.close();
    }
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
    GlobalConfiguration.QUERY_ADMISSION_HEAP_WATERMARK.reset();
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
  }

  private HeldRows suspended(final long megabytes, final Thread connection) {
    final HeldRows cursor = new HeldRows(megabytes);
    cursors.add(cursor);
    cursor.suspend(connection);
    return cursor;
  }

  private static void query(final long megabytes) {
    final QueryHeapTracker query = new QueryHeapTracker();
    try {
      query.charge(QueryHeapTracker.UNRESERVED_BYTES + megabytes * MB, "ORDER BY");
      assertThat(query.getReservedBytes()).isEqualTo(megabytes * MB);
    } finally {
      query.close();
    }
  }

  @Test
  void noneIsClosedWhenABudgetMadeSmallerLeavesNoRoomAnyway() {
    final QueryHeapTracker running = new QueryHeapTracker();
    try {
      running.charge(QueryHeapTracker.UNRESERVED_BYTES + 6 * MB, "ORDER BY");
      final HeldRows waiting = suspended(3, CONNECTION);
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(5L);

      assertThatThrownBy(() -> query(2)).isInstanceOf(QueryHeapBudgetExceededException.class);
      assertThat(waiting.closes).hasValue(0);
    } finally {
      running.close();
    }
  }

  @Test
  void theOnesIdleForTheLongestAreClosedAndNoMoreThanNeeded() {
    final HeldRows first = suspended(3, CONNECTION);
    final HeldRows empty = suspended(0, CONNECTION);
    final HeldRows second = suspended(3, CONNECTION);
    final HeldRows third = suspended(3, null);
    // Read on meanwhile: it is the one used last now
    assertThat(first.resume()).isTrue();
    first.suspend(CONNECTION);

    query(1);
    assertThat(cursors).as("there was room").allMatch(c -> c.closes.get() == 0);

    query(6);
    assertThat(second.closes).hasValue(1);
    assertThat(third.closes).hasValue(1);
    assertThat(first.closes).hasValue(0);
    assertThat(empty.closes).as("it holds nothing").hasValue(0);
    assertThat(second.resume()).isFalse();
    assertThat(second.isTerminated()).isFalse();
    assertThat(first.resume()).isTrue();
    assertThat(empty.resume()).isTrue();

    // A closed one stays closed
    second.suspend(CONNECTION);
    assertThat(second.resume()).isFalse();
    assertThat(second.closes).hasValue(1);
  }

  @Test
  void noneIsClosedForAQueryTheyCannotMakeRoomFor() {
    final HeldRows inUse = new HeldRows(5);
    cursors.add(inUse);
    final HeldRows idle = suspended(3, CONNECTION);

    assertThatThrownBy(() -> query(6)).isInstanceOf(QueryHeapBudgetExceededException.class);
    assertThatThrownBy(() -> query(11)).as("more than the whole budget").isInstanceOf(HeapLimitExceededException.class);
    assertThat(idle.closes).hasValue(0);
    assertThat(inUse.closes).hasValue(0);

    query(5);
    assertThat(idle.closes).hasValue(1);
    assertThat(inUse.closes).hasValue(0);
  }

  @Test
  void theCursorsOfAConnectionAreNotClosedByWhatItRuns() throws Exception {
    final HeldRows own = suspended(6, Thread.currentThread());
    assertThatThrownBy(() -> query(5)).isInstanceOf(QueryHeapBudgetExceededException.class);
    assertThat(own.closes).hasValue(0);

    CompletableFuture.runAsync(() -> query(5), task -> new Thread(task).start()).get(1, TimeUnit.MINUTES);
    assertThat(own.closes).hasValue(1);
    assertThat(own.resume()).isFalse();
  }

  @Test
  void aTerminatedCursorIsClosedOnlyWhileItIsSuspended() {
    final HeldRows cursor = suspended(1, CONNECTION);
    cursor.resume();
    cursor.terminate();
    assertThat(cursor.closes).hasValue(0);
    cursor.suspend(CONNECTION);
    cursor.terminate();
    cursor.terminate();
    assertThat(cursor.closes).hasValue(1);
    assertThat(cursor.isTerminated()).isTrue();
    assertThat(cursor.resume()).isFalse();
  }

  @Test
  void aQueryIsNotRefusedAdmissionForTheHeapTheyHold() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(4);
    GlobalConfiguration.QUERY_ADMISSION_HEAP_WATERMARK.setValue(80);
    // Another thread's query: one started from inside it would share its slot
    try (final QueryAdmissionGate.Ticket ignored = CompletableFuture.supplyAsync(gate::admit).get(1, TimeUnit.MINUTES)) {
      for (final long timeoutMs : new long[] { 0L, 50L }) {
        final HeldRows older = suspended(4, CONNECTION);
        final HeldRows newer = suspended(5, CONNECTION);
        gate.admit(timeoutMs).close();
        assertThat(older.closes).hasValue(1);
        assertThat(newer.closes).hasValue(0);
        newer.resume();
        newer.tracker.close();
      }

      // Held by what runs: there is nothing to close
      final HeldRows inUse = new HeldRows(9);
      cursors.add(inUse);
      assertThatThrownBy(() -> gate.admit(0)).isInstanceOf(QueryAdmissionException.class);
      assertThatThrownBy(() -> gate.admit(50)).isInstanceOf(QueryAdmissionException.class);
      assertThat(gate.getQueued()).isZero();
      assertThat(gate.getRunning()).isEqualTo(1);
    }
  }

  /** Connections that read their cursors on while queries need the room: each cursor is either taken back or closed, never both. */
  @Test
  void aCursorIsNeverClosedWhileItIsRead() throws Exception {
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicInteger lost = new AtomicInteger();
    final List<CompletableFuture<Void>> connections = new ArrayList<>();
    for (int i = 0; i < 4; i++)
      connections.add(CompletableFuture.runAsync(() -> {
        while (!stop.get()) {
          final HeldRows cursor;
          try {
            cursor = new HeldRows(2);
          } catch (final QueryHeapBudgetExceededException e) {
            continue;
          }
          boolean mine = true;
          for (int fetch = 0; mine && fetch < 20; fetch++) {
            cursor.suspend(Thread.currentThread());
            Thread.onSpinWait();
            mine = cursor.resume();
            if (mine) {
              assertThat(cursor.closes).hasValue(0);
              assertThat(cursor.tracker.getReservedBytes()).isEqualTo(2 * MB);
            }
          }
          if (mine)
            cursor.tracker.close();
          else
            lost.incrementAndGet();
        }
      }, task -> new Thread(task).start()));

    try {
      for (int i = 0; i < 2_000 || lost.get() == 0 && i < 1_000_000; i++)
        try {
          query(5);
        } catch (final QueryHeapBudgetExceededException e) {
          // the ones being read hold it
        }
    } finally {
      stop.set(true);
    }
    for (final CompletableFuture<Void> connection : connections)
      connection.get(1, TimeUnit.MINUTES);
    assertThat(lost).hasPositiveValue();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }
}
