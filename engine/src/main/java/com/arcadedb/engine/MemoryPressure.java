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
package com.arcadedb.engine;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.CoarseClock;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.ProcessMemory;
import com.arcadedb.utility.WaitBound;
import com.sun.management.HotSpotDiagnosticMXBean;

import java.lang.management.ManagementFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.logging.Level;

/**
 * How close the process is to the memory it can really have (issue #16310). The budgets of the queries count what queries hold; this looks
 * at the whole heap, garbage included, against what the machine or the container can still give, because that is what the kernel looks at
 * when it ends a process.
 * <p>
 * There is no pressure while the available memory covers everything the heap may still grow by: the collector then keeps the heap within
 * {@code -Xmx} by itself, and this class stays out of its way. When it does not, the collector waits for a limit the process never
 * reaches, so the scans, which are what fills a heap with garbage this fast, ask for the collection themselves ({@link #relieve()}).
 * <p>
 * The level follows the headroom, that is what the heap can take before the system has nothing left, as a share of the largest heap the
 * process can have. The high level starts at {@link GlobalConfiguration#QUERY_MEMORY_PRESSURE_THRESHOLD}, the very high one at half of it
 * and the critical one at a quarter. It is the worst case: most collectors commit memory well before they write it, which takes it from
 * the system only then, and they may write all of it before they use again what a collection freed (G1 fills a heap from its end). A query
 * is refused on the best case instead, where what is free is used first: a heap that is mostly free is no reason to refuse.
 * <p>
 * The level is sampled by whoever asks for it, at most once per window, so an idle database reads nothing.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class MemoryPressure {
  public static final int NONE      = 0;
  /** The page cache gives memory back, a scan asks for a collection and reads the smallest batches, a parallel one goes on with one worker. */
  public static final int HIGH      = 1;
  /** New queries wait in the admission queue, and every scan waits for the collection. */
  public static final int VERY_HIGH = 2;
  /** A query that scans is refused, when a collection does not help. */
  public static final int CRITICAL  = 3;

  // THE HEAP CAN GROW BY GIGABYTES PER SECOND: ONCE THE AVAILABLE MEMORY NO LONGER COVERS IT, THE LEVEL IS READ AT EVERY TICK OF THE CLOCK
  private static final long WINDOW_MS          = CoarseClock.RESOLUTION_MS;
  private static final long RELAXED_WINDOW_MS  = 200;
  // A COLLECTION THAT MADE LITTLE ROOM IS NOT REPEATED BEFORE THIS: THE HEAP IS FULL OF WHAT IS IN USE
  private static final long COLLECTION_EVERY_MS = 5_000;
  // NOR BEFORE THIS MANY TIMES THE TIME IT TOOK
  private static final long COLLECTION_IDLE_FACTOR = 20;
  private static final long LOG_EVERY_MS        = 30_000;
  // THE COLLECTIONS IN BETWEEN ARE COUNTED IN THE NEXT LINE
  private static final long LOG_COLLECTIONS_EVERY_MS = 5 * 60_000;

  /** What the JVM and the system answer. Replaced by the tests. */
  interface Source {
    long maxHeapBytes();

    long committedHeapBytes();

    long freeHeapBytes();

    /** The free part of the committed heap that may still cost memory of the system: what was not written yet. */
    long untouchedHeapBytes();

    /** -1 when unknown. */
    long availableBytes();

    /** @return false when the JVM was told to ignore the request (-XX:+DisableExplicitGC) */
    boolean collect();
  }

  private static final long    ZGC_PAGE_BYTES = 32L * 1024 * 1024;
  private static final boolean ZGC            = ManagementFactory.getGarbageCollectorMXBeans().stream()
      .anyMatch(collector -> collector.getName().contains("ZGC"));

  private static final boolean COLLECTION_DISABLED = isCollectionDisabled();
  // THE COLLECTORS THAT KEEP THE HEAP UNDER A SOFT LIMIT
  private static final boolean SOFT_LIMIT          = ZGC || ManagementFactory.getGarbageCollectorMXBeans().stream()
      .anyMatch(collector -> collector.getName().contains("Shenandoah"));

  static final Source SYSTEM = new Source() {
    @Override
    public long maxHeapBytes() {
      return Runtime.getRuntime().maxMemory();
    }

    @Override
    public long committedHeapBytes() {
      return Runtime.getRuntime().totalMemory();
    }

    @Override
    public long freeHeapBytes() {
      return Runtime.getRuntime().freeMemory();
    }

    @Override
    public long untouchedHeapBytes() {
      if (ZGC)
        // IT TAKES THE MEMORY WHEN IT COMMITS IT (AND MAPS IT THREE TIMES IN SOME VERSIONS, SO THE RESIDENT MEMORY SAYS NOTHING), BUT WHAT IS
        // FREE IN SMALL PAGES DOES NOT SERVE A LARGER BUFFER: IT THEN COMMITS MORE, A PAGE OF 32MB PER CORE IN A FEW MILLISECONDS
        return Math.min(Math.min(Runtime.getRuntime().freeMemory() / 2, ZGC_PAGE_BYTES * Runtime.getRuntime().availableProcessors()),
            Runtime.getRuntime().maxMemory() - Runtime.getRuntime().totalMemory());
      final long resident = ProcessMemory.residentBytes();
      if (resident < 0)
        return 0L;
      final long committed = Runtime.getRuntime().totalMemory();
      // WHAT IS NOT HEAP: THE CLASSES, THE CODE, AND THE TABLES OF THE COLLECTOR, A FEW PERCENT OF THE HEAP
      final long others = ManagementFactory.getMemoryMXBean().getNonHeapMemoryUsage().getCommitted() + committed / 32;
      return Math.max(0L, committed - Math.max(0L, resident - others));
    }

    @Override
    public long availableBytes() {
      return ProcessMemory.availableBytes();
    }

    @Override
    public boolean collect() {
      if (COLLECTION_DISABLED)
        return false;
      System.gc();
      return true;
    }
  };

  private static final    AtomicBoolean SAMPLING      = new AtomicBoolean();
  private static final    AtomicBoolean HEAP_CHECKED  = new AtomicBoolean();
  private static final    ReentrantLock COLLECTION    = new ReentrantLock();
  private static volatile Source        source        = SYSTEM;
  private static volatile int           level         = NONE;
  private static volatile long          nextSample    = 0L;
  private static volatile long          headroomBytes = -1L;
  // OF THE LAST SAMPLE: WHAT IS FREE IN THE HEAP, AND WHETHER THE BEST CASE IS WELL ABOVE THE THRESHOLD, NOT JUST PAST IT
  private static volatile long          lastFree      = Long.MAX_VALUE;
  private static volatile boolean       roomInside    = true;
  // UNDER COLLECTION: WHAT THE NEXT ONE WAITS FOR, A TIME (0 FOR NONE) OR THAT THE ROOM THE LAST ONE MADE IS MOSTLY TAKEN
  private static volatile long          nextCollection;
  private static volatile long          collectBelowFree = Long.MAX_VALUE;
  private static          long          lastLog;
  // UNDER COLLECTION: WHAT THE COLLECTIONS SINCE THE LAST LINE IN THE LOG COST
  private static          long          lastCollectionLog;
  private static          int           collections;
  private static          long          collectionNanos;

  private MemoryPressure() {
  }

  /** The current level, sampled again when the last sample is older than its window. */
  public static int getLevel() {
    if (CoarseClock.currentTimeMillis() >= nextSample && SAMPLING.compareAndSet(false, true))
      try {
        sample();
      } finally {
        SAMPLING.set(false);
      }
    return level;
  }

  /** Whether the pressure is critical. One volatile read when the last sample saw none, so it can be asked for every row. */
  public static boolean isCritical() {
    return level != NONE && getLevel() >= CRITICAL;
  }

  /** The level of the last sample, for a caller too hot to read a clock: a plain volatile read. */
  static int lastLevel() {
    return level;
  }

  /** What the heap could still take at the last sample, or -1 when the available memory is unknown or covers the whole heap. */
  public static long getHeadroomBytes() {
    return headroomBytes;
  }

  private static void sample() {
    final Source from = source;
    final int threshold = GlobalConfiguration.QUERY_MEMORY_PRESSURE_THRESHOLD.getValueAsInteger();
    final long max = from.maxHeapBytes();
    final long committed = from.committedHeapBytes();
    // WHAT THE HEAP CAN STILL TAKE FROM THE SYSTEM. NOT max - committed: WITH -Xms EQUAL TO -Xmx ALL OF IT IS COMMITTED BEFORE ANY OF IT IS WRITTEN
    final long untouched = threshold <= 0 ? 0L : from.untouchedHeapBytes();
    final long growth = max - committed + untouched;
    // A HEAP THAT HAS ALL ITS MEMORY TAKES NOTHING MORE: NOTHING TO READ
    final long available = threshold <= 0 || growth <= 0 ? -1L : from.availableBytes();

    int newLevel = NONE;
    long headroom = -1L;
    long free = Long.MAX_VALUE;
    boolean roomy = true;
    if (available >= 0 && available < growth) {
      free = from.freeHeapBytes();
      final long reachable = committed - untouched + available;
      // WHAT THE HEAP CAN TAKE WHEN IT WRITES THE MEMORY IT NEVER WROTE FIRST, AND WHEN IT DOES SO LAST
      headroom = untouched >= available ? available : available - untouched + free;
      final long bestHeadroom = available + Math.max(0L, free - untouched);
      final int percentage = Math.min(threshold, 100);
      newLevel = levelOf(headroom, reachable, percentage);
      if (newLevel == CRITICAL && levelOf(bestHeadroom, reachable, percentage) < CRITICAL)
        newLevel = VERY_HIGH;
      roomy = levelOf(bestHeadroom, reachable, Math.min(threshold * 3 / 2, 100)) == NONE;
    }
    lastFree = free;
    roomInside = roomy;
    if (newLevel == NONE)
      // THE ROOM THE LAST COLLECTION MADE SAYS NOTHING ABOUT THE NEXT TIME THE MEMORY GETS SHORT
      collectBelowFree = Long.MAX_VALUE;
    headroomBytes = headroom;
    final int previous = level;
    level = newLevel;
    nextSample = CoarseClock.currentTimeMillis() + (headroom >= 0 ? WINDOW_MS : RELAXED_WINDOW_MS);

    if (newLevel >= VERY_HIGH && newLevel > previous)
      logPressure(newLevel, headroom, max, committed, available);
  }

  static int levelOf(final long headroom, final long ceiling, final int threshold) {
    // DOUBLES: A SHARE OF A HEAP OF ANY SIZE, WITH NO OVERFLOW TO THINK OF
    final double percent = headroom * 100D / Math.max(1L, ceiling);
    if (percent >= threshold)
      return NONE;
    if (percent >= threshold / 2D)
      return HIGH;
    return percent >= threshold / 4D ? VERY_HIGH : CRITICAL;
  }

  /** Under {@link #SAMPLING}. */
  private static void logPressure(final int newLevel, final long headroom, final long max, final long committed, final long available) {
    final long now = System.currentTimeMillis();
    if (now - lastLog < LOG_EVERY_MS)
      return;
    lastLog = now;
    LogManager.instance().log(MemoryPressure.class, Level.WARNING,
        "%s memory pressure: the heap can take %s more (committed=%s, max=%s, available on the system or container=%s). Slowing down the scans. Lower -Xmx to what the system can give, or give it more memory",
        null, newLevel == CRITICAL ? "Critical" : "Very high", FileUtils.getSizeAsString(headroom), FileUtils.getSizeAsString(committed),
        FileUtils.getSizeAsString(max), FileUtils.getSizeAsString(available));
  }

  /**
   * To call by a scan before it reads a batch: with a high pressure one of the scans has the JVM collect the heap, and with a very high one
   * the others wait for it. The collector would not start by itself, because it looks at {@code -Xmx}. It never refuses anything, and it is
   * a volatile read and a look at a coarse clock when there is no pressure.
   *
   * @param guard the bound of the statement the scan belongs to, which ends the wait for a collection somebody else runs, or null
   */
  static void relieve(final WaitBound guard) {
    final int current = getLevel();
    if (current >= VERY_HIGH || current == HIGH && !COLLECTION.isLocked())
      if (COLLECTION.isLocked() || isCollectionDue())
        collectFor(HIGH, guard);
  }

  private static boolean isCollectionDue() {
    return lastFree < collectBelowFree && (nextCollection == 0L || System.nanoTime() - nextCollection >= 0);
  }

  private static void collectFor(final int atLeast, final WaitBound guard) {
    if (guard != null)
      guard.lock(COLLECTION);
    else
      // noopengrep: lock-not-released-in-finally - either branch takes it as the last statement before the try that releases it
      COLLECTION.lock();
    try {
      if (getLevel() < atLeast || !isCollectionDue())
        return;
      final long usedBefore = usedHeapBytes();
      final long availableBefore = Math.max(0L, source.availableBytes());
      final long begin = System.nanoTime();
      final boolean collected = source.collect();
      final long end = System.nanoTime();
      nextSample = 0L;
      final boolean relieved = getLevel() == NONE;
      if (collected)
        logCollection(end - begin, usedBefore, availableBefore);
      // THE ROOM IS THERE BUT THE HEAP DID NOT GIVE IT BACK TO THE SYSTEM: THE LEVEL STAYS HIGH, AND SAYS NOTHING ABOUT THE NEXT ONE
      collectBelowFree = relieved || !roomInside ? Long.MAX_VALUE : lastFree / 2;
      // THE HEAP IS FULL OF WHAT IS IN USE: COLLECTING IT OVER AND OVER ONLY BURNS CPU, AND
      // STOPS THE JVM FOR SECONDS WHEN THE COLLECTOR IS NOT A CONCURRENT ONE AND THE HEAP IS LARGE
      nextCollection = roomInside ? 0L : end + Math.max(COLLECTION_EVERY_MS * 1_000_000L, (end - begin) * COLLECTION_IDLE_FACTOR);
    } finally {
      COLLECTION.unlock();
    }
  }

  /** The value in effect: the option can be given more than once, and in more than one place. */
  private static boolean isCollectionDisabled() {
    try {
      final HotSpotDiagnosticMXBean jvm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
      return jvm != null && Boolean.parseBoolean(jvm.getVMOption("DisableExplicitGC").getValue());
    } catch (final RuntimeException | LinkageError e) {
      // A JVM WITHOUT THE BEAN OR THE OPTION: IT IS ASKED ANYWAY
      return false;
    }
  }

  private static long usedHeapBytes() {
    return source.committedHeapBytes() - source.freeHeapBytes();
  }

  /**
   * Under {@link #COLLECTION}. A collection asked for from here means that the JVM may use more memory than there is: it works, but whoever
   * runs the server has to know, or the settings are never fixed.
   */
  private static void logCollection(final long nanos, final long usedBefore, final long availableBefore) {
    ++collections;
    collectionNanos += nanos;
    final long now = System.currentTimeMillis();
    if (now - lastCollectionLog < LOG_COLLECTIONS_EVERY_MS)
      return;
    LogManager.instance().log(MemoryPressure.class, Level.WARNING,
        "The memory settings of this JVM need attention: a scan had to ask for a garbage collection (System.gc()), because the heap can grow up to %s and only %s of memory were left on the machine or container. The heap in use went from %s to %s in %d ms (since the last time this was logged: collections=%d, total time=%d ms). This keeps the operating system from killing the process, but it slows the server down. Lower -Xmx%s, or give the machine or container more memory",
        null, FileUtils.getSizeAsString(source.maxHeapBytes()), FileUtils.getSizeAsString(availableBefore),
        FileUtils.getSizeAsString(usedBefore), FileUtils.getSizeAsString(usedHeapBytes()), nanos / 1_000_000L, collections,
        collectionNanos / 1_000_000L, SOFT_LIMIT ? ", set -XX:SoftMaxHeapSize below it" : "");
    lastCollectionLog = now;
    collections = 0;
    collectionNanos = 0L;
  }

  /**
   * Waits up to {@code maxWaitMs} for the level to leave {@link #CRITICAL}, after a collection.
   *
   * @param guard the bound of the statement that waits, which ends the wait when its deadline passes or it is terminated
   *
   * @return false when the pressure is still critical
   */
  public static boolean awaitRelief(final long maxWaitMs, final WaitBound guard) {
    final long deadline = System.nanoTime() + maxWaitMs * 1_000_000L;
    // THE THREADS THAT ARRIVE DURING A COLLECTION WAIT FOR IT, THEN LOOK AGAIN
    collectFor(CRITICAL, guard);
    while (getLevel() >= CRITICAL) {
      // FIRST: A STATEMENT OUT OF TIME IS ANSWERED AS SUCH, WITH ITS PARTIAL RESULTS WHEN IT ASKED FOR THEM
      guard.check();
      if (System.nanoTime() - deadline >= 0)
        return false;
      try {
        guard.sleep(WINDOW_MS);
      } catch (final InterruptedException e) {
        // THE CALLER GOES ON: WHOEVER INTERRUPTED THE THREAD IS ANSWERED BY THE NEXT INTERRUPTIBLE CALL
        Thread.currentThread().interrupt();
        return true;
      }
    }
    return true;
  }

  /** Warns, once per JVM, when the heap is allowed to grow past what the machine or the container can give. */
  static void checkMaxHeap() {
    if (HEAP_CHECKED.compareAndSet(false, true)) {
      final String warning = maxHeapWarning(source.maxHeapBytes(), source.committedHeapBytes() - source.untouchedHeapBytes(),
          source.availableBytes(), ProcessMemory::totalBytes);
      if (warning != null)
        LogManager.instance().log(MemoryPressure.class, Level.WARNING, "%s", null, warning);
    }
  }

  /** @param taken the part of the heap that already has memory of the system */
  static String maxHeapWarning(final long max, final long taken, final long available, final LongSupplier total) {
    if (max == Long.MAX_VALUE)
      return null;
    // WHERE THE AVAILABLE MEMORY IS UNKNOWN THE WHOLE MEMORY OF THE MACHINE IS THE BEST BOUND THERE IS
    final long reachable = available >= 0 ? taken + available : total.getAsLong();
    if (reachable <= 0 || max <= reachable)
      return null;
    return "The maximum heap (" + FileUtils.getSizeAsString(max) + ") is larger than the memory this process can have now ("
        + FileUtils.getSizeAsString(reachable)
        + "): the operating system may kill the process before the heap is full, with no OutOfMemoryError. Lower -Xmx, or with ZGC or Shenandoah set -XX:SoftMaxHeapSize";
  }

  /** For the tests: {@code null} goes back to the real readings. */
  static void setSource(final Source newSource) {
    COLLECTION.lock();
    try {
      source = newSource != null ? newSource : SYSTEM;
      nextCollection = 0L;
      collectBelowFree = Long.MAX_VALUE;
      nextSample = 0L;
      lastCollectionLog = 0L;
      collections = 0;
      collectionNanos = 0L;
      if (newSource == null)
        level = NONE;
    } finally {
      COLLECTION.unlock();
    }
  }
}
