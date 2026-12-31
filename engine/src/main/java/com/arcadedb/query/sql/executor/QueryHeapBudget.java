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
import com.arcadedb.engine.MemoryPressure;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.WaitBound;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * The heap the in-memory buffers of all the queries running in the JVM may hold at once, across every database:
 * {@link GlobalConfiguration#QUERY_MAX_HEAP_RAM} (issue #8591).
 * <p>
 * {@link GlobalConfiguration#QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP} caps what one operation of one query holds, which
 * protects against a single runaway query but not against many large ones at once: the incident behind #8583 had 55
 * concurrent requests, each well under that cap, holding 64 GB together. Here every query reserves the estimated size
 * of its buffers, through its {@link QueryHeapTracker}, and a reservation past the budget fails the query that asked, unless
 * closing results no client is reading makes room for it ({@link SuspendedCursor}).
 * <p>
 * The trackers reserve in chunks, so this counter is touched a few dozen times by a query that buffers gigabytes and
 * never by one that buffers less than {@link QueryHeapTracker#UNRESERVED_BYTES}. The limit is read from the setting on
 * every reservation, so a change applies to the next one.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class QueryHeapBudget {
  /** How long a scan waits for the memory pressure to ease before it is refused. */
  private static final long       MEMORY_PRESSURE_MAX_WAIT_MS = 1_000;

  private static final AtomicLong RESERVED = new AtomicLong();
  private static final AtomicLong PEAK     = new AtomicLong();
  private static final LongAdder  REFUSALS     = new LongAdder();
  private static final LongAdder  SCAN_SHRINKS = new LongAdder();

  private QueryHeapBudget() {
  }

  /** The budget in bytes, or 0 when it is disabled. */
  public static long getLimitBytes() {
    final long megabytes = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValueAsLong();
    if (megabytes <= 0)
      return 0L;
    // A VALUE TOO LARGE FOR BYTES IN A LONG IS A BUDGET NOTHING REACHES
    return megabytes < Long.MAX_VALUE / (1024 * 1024) ? megabytes * 1024 * 1024 : Long.MAX_VALUE;
  }

  public static boolean isEnabled() {
    return GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValueAsLong() > 0;
  }

  /**
   * The bytes the running queries may still reserve: what is left of the budget, {@link Long#MAX_VALUE} when it is disabled.
   * What a scan reads ahead of the query uses it to shrink its batches as the budget fills (issue #9404).
   */
  public static long getAvailableBytes() {
    final long limit = getLimitBytes();
    return limit <= 0 ? Long.MAX_VALUE : Math.max(0L, limit - RESERVED.get());
  }

  /** The bytes the running queries hold reserved right now. */
  public static long getReservedBytes() {
    return RESERVED.get();
  }

  /** The most bytes the queries held reserved at once since the JVM started. */
  public static long getPeakReservedBytes() {
    return PEAK.get();
  }

  /** How many batches a scan read with its read-ahead reduced because the budget was nearly full, since the JVM started (issue #9404). */
  public static long getScanBatchesShrunk() {
    return SCAN_SHRINKS.sum();
  }

  /** A scan read a batch with its read-ahead reduced by the budget: see {@link #getAvailableBytes()}. */
  public static void scanBatchShrunk() {
    SCAN_SHRINKS.increment();
  }

  /**
   * To call for every batch, or row, a query scans (issue #16310). A scan that keeps nothing reserves nothing, yet what it reads fills the heap with
   * garbage faster than the collector may take it away, and a heap allowed to grow past the memory of the machine or the container
   * gets the process killed. When there is next to no memory left the scan waits for the collector, and fails if that does not help. It
   * is one volatile read as long as there is memory.
   * <p>
   * It belongs to the queries only: the scans of an index build, a check or a recovery are slowed down but never refused.
   *
   * @param guard the bound of the statement: a wait does not outlive its deadline
   *
   * @throws QueryHeapBudgetExceededException when the pressure stays critical. Transient, as any refusal of this budget
   */
  public static void checkMemoryPressure(final WaitBound guard) {
    // SMALL ENOUGH TO BE INLINED IN THE LOOP OF A SCAN: THE REST IS IN A METHOD OF ITS OWN
    if (MemoryPressure.isCritical())
      awaitMemory(guard);
  }

  private static void awaitMemory(final WaitBound guard) {
    if (MemoryPressure.awaitRelief(MEMORY_PRESSURE_MAX_WAIT_MS, guard))
      return;
    refused();
    throw new QueryHeapBudgetExceededException(
        "The query was stopped because the process is running out of memory: the heap can take only " + FileUtils.getSizeAsString(
            Math.max(0L, MemoryPressure.getHeadroomBytes())) + " more before the operating system or the container ends it (max heap="
            + FileUtils.getSizeAsString(Runtime.getRuntime().maxMemory()) + "). Retry later, lower -Xmx to what the system can give, or set "
            + GlobalConfiguration.QUERY_MEMORY_PRESSURE_THRESHOLD.getKey() + " to 0 to disable this check");
  }

  /** How many times a query was refused heap since the JVM started. */
  public static long getRefusals() {
    return REFUSALS.sum();
  }

  /**
   * Reserves {@code bytes} unless that takes the reservations past {@code limit}.
   *
   * @param limit the budget in bytes, as {@link #getLimitBytes()} answered it; 0 reserves without a bound
   */
  static boolean tryReserve(final long bytes, final long limit) {
    long current;
    do {
      current = RESERVED.get();
      if (limit > 0 && current + bytes > limit)
        return false;
    } while (!RESERVED.compareAndSet(current, current + bytes));

    final long now = current + bytes;
    long peak;
    while (now > (peak = PEAK.get()) && !PEAK.compareAndSet(peak, now)) {
      // RETRY: ANOTHER RESERVATION MOVED THE PEAK MEANWHILE
    }
    return true;
  }

  static void release(final long bytes) {
    RESERVED.addAndGet(-bytes);
  }

  static void refused() {
    REFUSALS.increment();
  }
}
