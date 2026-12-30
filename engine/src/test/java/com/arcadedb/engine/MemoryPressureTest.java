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
import com.arcadedb.TestHelper;
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Issue #16310: the reaction to a process that runs out of the memory the machine or the container can give, before -Xmx is reached. The
 * readings are replaced, so the levels do not depend on the machine the test runs on.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class MemoryPressureTest extends TestHelper {
  private static final long GB = 1024L * 1024 * 1024;

  private static class FakeSource implements MemoryPressure.Source {
    volatile long max       = 16 * GB;
    volatile long committed = 4 * GB;
    volatile long free      = 0;
    volatile long untouched = 0;
    volatile long available = -1;
    volatile int  collections;
    volatile long freedByACollection;
    volatile Runnable onCollect;
    volatile boolean  collectionDisabled;

    @Override
    public long maxHeapBytes() {
      return max;
    }

    @Override
    public long committedHeapBytes() {
      return committed;
    }

    @Override
    public long freeHeapBytes() {
      return free;
    }

    @Override
    public long untouchedHeapBytes() {
      return untouched;
    }

    @Override
    public long availableBytes() {
      return available;
    }

    @Override
    public boolean collect() {
      if (collectionDisabled)
        return false;
      ++collections;
      if (onCollect != null)
        onCollect.run();
      free += freedByACollection;
      return true;
    }
  }

  private record WarningCollector(List<String> warnings) implements Logger {
    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      log(requester, level, message, exception, context,
          new Object[] { arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15, arg16, arg17 });
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      if (level == Level.WARNING && requester == MemoryPressure.class && message.contains("System.gc()"))
        warnings.add(message.formatted(args));
    }

    @Override
    public void flush() {
    }
  }

  private final FakeSource source = new FakeSource();

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("Doc", 1);
      database.getSchema().createVertexType("Node", 1);
      for (int i = 0; i < 3_000; i++) {
        database.newDocument("Doc").set("id", i).set("text", "x".repeat(200)).save();
        database.newVertex("Node").set("id", i).save();
      }
    });
  }

  @Override
  protected void endTest() {
    MemoryPressure.setSource(null);
    GlobalConfiguration.QUERY_MEMORY_PRESSURE_THRESHOLD.reset();
  }

  @Test
  void theLevelFollowsTheHeadroom() {
    // THE LARGEST HEAP POSSIBLE IS WHAT IS COMMITTED, 4 GB, PLUS WHAT IS AVAILABLE
    source.available = 2 * GB;
    assertLevel(MemoryPressure.NONE);
    source.available = GB;
    assertLevel(MemoryPressure.HIGH);
    source.available = GB / 2;
    assertLevel(MemoryPressure.VERY_HIGH);
    source.available = GB / 4;
    assertLevel(MemoryPressure.CRITICAL);
    // THE FREE PART OF THE COMMITTED HEAP IS ROOM TOO
    source.free = 2 * GB;
    assertLevel(MemoryPressure.NONE);
    // UNLESS IT WAS NEVER WRITTEN: THE SYSTEM HAS STILL TO GIVE IT
    source.untouched = 2 * GB;
    assertLevel(MemoryPressure.VERY_HIGH);
    source.available = GB / 16;
    assertLevel(MemoryPressure.CRITICAL);
    // A HEAP WITH ROOM IN WHAT IT ALREADY WROTE IS NO REASON TO REFUSE A QUERY, WHATEVER THE COLLECTOR WRITES FIRST
    source.free = 3 * GB;
    assertLevel(MemoryPressure.VERY_HIGH);
  }

  @Test
  void noPressureWhenTheMemoryCoversTheHeapOrIsUnknownOrTheCheckIsOff() {
    source.max = source.committed + 1_000;
    source.available = 2_000;
    assertLevel(MemoryPressure.NONE);
    source.max = 16 * GB;
    source.available = -1;
    assertLevel(MemoryPressure.NONE);
    source.available = 0;
    assertLevel(MemoryPressure.CRITICAL);
    GlobalConfiguration.QUERY_MEMORY_PRESSURE_THRESHOLD.setValue(0);
    assertLevel(MemoryPressure.NONE);
  }

  /** The level is read again by itself once its window is over: nobody has to announce that the memory came back. */
  @Test
  void theLevelIsSampledAgain() {
    source.available = 0;
    assertLevel(MemoryPressure.CRITICAL);
    source.available = 16 * GB;
    await().atMost(Duration.ofSeconds(30)).until(() -> MemoryPressure.getLevel() == MemoryPressure.NONE);
  }

  @Test
  void aScanIsRefusedWhenACollectionDoesNotHelp() {
    source.available = 0;
    assertLevel(MemoryPressure.CRITICAL);
    final long refusals = QueryHeapBudget.getRefusals();
    for (final String query : new String[] { "select from Doc where id < 0", "select from Doc", "select max(id) from Doc" })
      assertRefused("sql", query);
    for (final String query : new String[] { "MATCH (n:Node) WHERE n.id < 0 RETURN n", "MATCH (n) WHERE n.id < 0 RETURN n.id" })
      assertRefused("opencypher", query);
    assertThat(QueryHeapBudget.getRefusals()).isGreaterThanOrEqualTo(refusals + 5);
    assertThat(source.collections).as("not one collection per refused query").isBetween(1, 3);
  }

  @Test
  void aScanGoesOnWhenACollectionMakesRoom() {
    source.available = 0;
    source.freedByACollection = 3 * GB;
    assertLevel(MemoryPressure.CRITICAL);
    assertThat(count("sql", "select from Doc where id >= 0")).isEqualTo(3_000);
    assertThat(source.collections).isEqualTo(1);
  }

  /** The JVM waits for -Xmx to collect: the scans ask before, again and again while it helps, and seldom when it does not. */
  @Test
  void aScanAsksForACollectionWhenTheMemoryGetsShort() {
    source.available = GB / 2;
    source.freedByACollection = 3 * GB;
    for (int round = 1; round <= 3; round++) {
      source.free = 0;
      MemoryPressure.setSource(source);
      assertThat(count("sql", "select from Doc where id >= 0")).isEqualTo(3_000);
      assertThat(source.collections).isEqualTo(round);
    }

    source.free = 0;
    source.freedByACollection = 0;
    source.collections = 0;
    MemoryPressure.setSource(source);
    for (int i = 0; i < 20; i++)
      MemoryPressure.relieve(null);
    assertThat(source.collections).isEqualTo(1);
  }

  /** Whoever runs the server has to know that the memory settings are wrong, but not once per collection. */
  @Test
  void theCollectionsAreReportedInTheLogWithWhatToDo() {
    final List<String> warnings = new CopyOnWriteArrayList<>();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new WarningCollector(warnings));
    try {
      source.available = GB;
      source.freedByACollection = 3 * GB;
      assertLevel(MemoryPressure.HIGH);
      for (int round = 1; round <= 3; round++) {
        MemoryPressure.relieve(null);
        assertThat(source.collections).isEqualTo(round);
        source.free = 0;
        // THE LAST SAMPLE EXPIRES
        await().atMost(Duration.ofMinutes(1)).until(() -> MemoryPressure.getLevel() == MemoryPressure.HIGH);
      }
      assertThat(warnings).hasSize(1);
      assertThat(warnings.getFirst()).contains("System.gc()", "grow up to 16.00GB", "only 1024.00MB", "from 4.00GB to 1024.00MB", "Lower -Xmx");

      warnings.clear();
      source.collectionDisabled = true;
      assertLevel(MemoryPressure.HIGH);
      MemoryPressure.relieve(null);
      assertThat(warnings).as("a collection the JVM ignores is not reported").isEmpty();
    } finally {
      LogManager.instance().setLogger(previous);
    }
  }

  @Test
  void theScansGoOnUnderAHighPressure() {
    for (final long available : new long[] { GB, GB / 2 }) {
      source.available = available;
      MemoryPressure.setSource(source);
      assertThat(MemoryPressure.getLevel()).isGreaterThan(MemoryPressure.NONE);
      assertThat(count("sql", "select from Doc where id >= 0")).isEqualTo(3_000);
      assertThat(count("sql", "select id, count(*) from Doc group by id")).isEqualTo(3_000);
      assertThat(count("opencypher", "MATCH (n:Node) WHERE n.id >= 0 RETURN n")).isEqualTo(3_000);
    }
  }

  /** With -Xms equal to -Xmx the whole heap is committed from the start, and takes its memory only when it is written. */
  @Test
  void aHeapCommittedInFullIsWatchedToo() {
    source.committed = source.max;
    source.free = 15 * GB;
    source.untouched = 15 * GB;
    source.available = GB / 32;
    assertLevel(MemoryPressure.CRITICAL);
    source.untouched = 0;
    assertLevel(MemoryPressure.NONE);
  }

  @Test
  void theWaitForTheMemoryDoesNotOutliveTheDeadlineOfTheQuery() {
    source.available = 0;
    assertLevel(MemoryPressure.CRITICAL);
    assertThatThrownBy(() -> MemoryPressure.awaitRelief(600_000, WorkGuard.forDeadline("the test", System.currentTimeMillis() + 50)))
        .isInstanceOf(TimeoutException.class);
  }

  /** The collection another scan runs can take longer than the time the query has left. */
  @Test
  void theWaitForTheCollectionOfAnotherScanEndsAtTheDeadline() throws Exception {
    final CountDownLatch collecting = new CountDownLatch(1);
    final CountDownLatch finish = new CountDownLatch(1);
    source.available = 0;
    source.onCollect = () -> {
      collecting.countDown();
      try {
        finish.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    assertLevel(MemoryPressure.CRITICAL);
    final Thread other = new Thread(() -> MemoryPressure.relieve(null));
    other.start();
    try {
      collecting.await();
      // ON ANOTHER THREAD: A WAIT WITH NO BOUND MUST FAIL THE TEST, NOT HANG IT
      final CompletableFuture<Void> waiting = CompletableFuture.runAsync(
          () -> MemoryPressure.relieve(WorkGuard.forDeadline("the test", System.currentTimeMillis() + 50)));
      assertThatThrownBy(() -> waiting.get(2, TimeUnit.MINUTES)).hasCauseInstanceOf(TimeoutException.class);
    } finally {
      finish.countDown();
      other.join();
    }
  }

  @Test
  void aNewQueryWaitsForTheRunningOnesUnderAVeryHighPressure() {
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(100L);
    final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();
    source.available = GB / 2;
    assertLevel(MemoryPressure.VERY_HIGH);
    try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
      // FROM ANOTHER THREAD: A QUERY STARTED BY THE ONE THAT HOLDS THE SLOT SHARES IT
      assertThat(CompletableFuture.supplyAsync(() -> isAdmitted(gate)).join()).isFalse();
      MemoryPressure.setSource(null);
      assertThat(CompletableFuture.supplyAsync(() -> isAdmitted(gate)).join()).isTrue();
    } finally {
      GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
    }
  }

  /** Writes, and the scans of the engine itself, are never refused. */
  @Test
  void aCommitAndAnIndexBuildAreNotRefused() {
    source.available = 0;
    assertLevel(MemoryPressure.CRITICAL);
    database.transaction(() -> database.newDocument("Doc").set("id", 3_000).save());
    database.command("sql", "create property Doc.id integer").close();
    database.command("sql", "create index on Doc (id) unique").close();
    assertThat(database.countType("Doc", true)).isEqualTo(3_001);
    assertThat(database.lookupByKey("Doc", "id", 3_000).hasNext()).isTrue();
  }

  @Test
  void aHeapLargerThanTheMemoryIsReportedOnce() {
    assertThat(MemoryPressure.maxHeapWarning(16 * GB, GB, 7 * GB, () -> 64 * GB)).contains("-Xmx").contains("SoftMaxHeapSize");
    assertThat(MemoryPressure.maxHeapWarning(8 * GB, GB, 7 * GB, () -> 64 * GB)).isNull();
    // -Xms EQUAL TO -Xmx: NOTHING WAS TAKEN YET
    assertThat(MemoryPressure.maxHeapWarning(8 * GB, 0, GB, () -> 2 * GB)).isNotNull();
    // UNKNOWN AVAILABLE MEMORY: THE WHOLE MEMORY OF THE MACHINE IS THE BOUND
    assertThat(MemoryPressure.maxHeapWarning(16 * GB, GB, -1, () -> 64 * GB)).isNull();
    assertThat(MemoryPressure.maxHeapWarning(96 * GB, GB, -1, () -> 64 * GB)).isNotNull();
    assertThat(MemoryPressure.maxHeapWarning(96 * GB, GB, -1, () -> -1)).isNull();
    assertThat(MemoryPressure.maxHeapWarning(Long.MAX_VALUE, GB, GB, () -> GB)).isNull();
  }

  private static boolean isAdmitted(final QueryAdmissionGate gate) {
    try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
      return true;
    } catch (final QueryAdmissionException e) {
      return false;
    }
  }

  private void assertLevel(final int expected) {
    // SETTING THE SOURCE DROPS THE LAST SAMPLE
    MemoryPressure.setSource(source);
    assertThat(MemoryPressure.getLevel()).isEqualTo(expected);
  }

  private void assertRefused(final String language, final String query) {
    assertThatThrownBy(() -> count(language, query)).as(query).isInstanceOf(QueryHeapBudgetExceededException.class)
        .hasMessageContaining("running out of memory");
  }

  private int count(final String language, final String query) {
    int rows = 0;
    try (final ResultSet rs = database.query(language, query)) {
      for (; rs.hasNext(); rs.next())
        ++rows;
    }
    return rows;
  }
}
