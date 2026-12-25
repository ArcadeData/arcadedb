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
package com.arcadedb.index.vector;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.utility.StallAwareStopwatch;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15591: the inactivity rebuilds of every vector index of the JVM are triggered by one scheduler, whose threads never build: a
 * timer thread per index is what it replaces.
 */
@Tag("vector")
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class VectorInactivitySchedulerTest extends TestHelper {
  private static final int      WINDOW_MS = 300;
  private static final Duration SETTLE    = Duration.ofMinutes(2);

  /** An earlier build gives its permit back after its counters say it is done: the permits are compared below. */
  @BeforeEach
  void awaitEarlierBuilds() {
    Awaitility.await("no build of an earlier test is running").atMost(SETTLE).until(
        () -> threads("VectorIndex-InactivityRebuild-").isEmpty() && threads("VectorIndex-AsyncRebuild-").isEmpty());
  }

  @Test
  void aSmallIndexIsRebuiltAfterItsWindow() {
    final LSMVectorIndex index = createIndex("Doc", WINDOW_MS);
    write("Doc", 50);

    awaitRebuilt(index);
    assertThat(index.isInactivityRebuildArmed()).as("nothing is left to wait for").isFalse();
  }

  @Test
  void aBusyPermitIsRetriedAtTheNextWindow() throws Exception {
    final LSMVectorIndex index = createIndex("Doc", WINDOW_MS);
    LSMVectorIndex.acquireAllRebuildPermitsForTest();
    try {
      write("Doc", 50);
      // From here on the window is over for every task that fires, so the next one to fire asks for a permit
      Thread.sleep(WINDOW_MS * 2L);
      Awaitility.await("armed").atMost(SETTLE).until(index::isInactivityRebuildArmed);
      final Object asking = index.rebuildScheduler().armedInactivityTaskForTest();
      Awaitility.await("it found no permit and armed another").atMost(SETTLE).until(() -> {
        final Object armed = index.rebuildScheduler().armedInactivityTaskForTest();
        return armed != null && armed != asking;
      });

      assertThat(index.getStats().get("mutationsSinceRebuild")).as("no permit, no build").isEqualTo(50L);
    } finally {
      LSMVectorIndex.releaseAllRebuildPermitsForTest();
    }
    awaitRebuilt(index);
  }

  @Test
  void manyArmedIndexesUseOnlyTheSchedulersThreads() {
    for (int i = 0; i < 20; i++) {
      final LSMVectorIndex index = createIndex("Doc" + i, 60_000);
      write("Doc" + i, 1);
      assertThat(index.isInactivityRebuildArmed()).isTrue();
    }

    assertThat(threads("VectorIndex-InactivityTimer-")).isEmpty();
    assertThat(threads("ArcadeDB Vector Inactivity-")).hasSizeBetween(1, 2).allMatch(Thread::isDaemon);
  }

  @Test
  void closingTheDatabaseRemovesItsTasks() {
    final int before = VectorInactivityScheduler.queuedTasksForTesting();
    createIndex("Doc", 60_000);
    write("Doc", 1);
    assertThat(VectorInactivityScheduler.queuedTasksForTesting()).isEqualTo(before + 1);

    reopenDatabase();

    assertThat(VectorInactivityScheduler.queuedTasksForTesting()).isEqualTo(before);
  }

  @Test
  void aSmallBuildDoesNotRunOnTheScheduler() {
    final LSMVectorIndex index = createIndex("Doc", WINDOW_MS);
    final AtomicReference<String> builder = new AtomicReference<>();
    index.rebuildScheduler().setBeforeInactivityBuildForTest(() -> builder.set(Thread.currentThread().getName()));
    write("Doc", 50);

    awaitRebuilt(index);
    assertThat(builder.get()).isEqualTo("VectorIndex-InactivityRebuild-" + index.getName());
  }

  /** Two builds are held, as many as the scheduler has threads: a window that ends meanwhile is still served. */
  @Test
  void slowBuildsDoNotDelayOtherIndexes() throws Exception {
    final LSMVectorIndex first = createIndex("First", WINDOW_MS);
    final LSMVectorIndex second = createIndex("Second", WINDOW_MS);
    final CountDownLatch building = new CountDownLatch(2);
    final CountDownLatch release = new CountDownLatch(1);
    first.rebuildScheduler().setBeforeInactivityBuildForTest(() -> hold(building, release));
    second.rebuildScheduler().setBeforeInactivityBuildForTest(() -> hold(building, release));

    withOneMorePermit(() -> {
      try {
        write("First", 50);
        write("Second", 50);
        assertThat(building.await(2, TimeUnit.MINUTES)).as("both builds started").isTrue();

        final CountDownLatch fired = new CountDownLatch(1);
        VectorInactivityScheduler.schedule(fired::countDown, 1);
        assertThat(fired.await(2, TimeUnit.MINUTES)).as("another index's window is served").isTrue();
      } finally {
        release.countDown();
      }
      awaitRebuilt(first);
      awaitRebuilt(second);
    });
  }

  /** With a permit to spare, only the index itself can refuse a second build of its own. */
  @Test
  void aWriteDuringTheBuildDoesNotStartASecondOne() throws Exception {
    final LSMVectorIndex index = createIndex("Doc", WINDOW_MS);
    final CountDownLatch building = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicInteger builds = new AtomicInteger();
    index.rebuildScheduler().setBeforeInactivityBuildForTest(() -> {
      builds.incrementAndGet();
      hold(building, release);
    });

    withOneMorePermit(() -> {
      try {
        write("Doc", 50);
        assertThat(building.await(2, TimeUnit.MINUTES)).as("the build started").isTrue();
        write("Doc", 1);
        Awaitility.await("the late window ends").atMost(SETTLE).until(index.rebuildScheduler()::inactivityWindowEndedDuringBuildForTest);

        assertThat(builds.get()).as("one build at a time").isEqualTo(1);
        Awaitility.await("the late write is still waiting").atMost(SETTLE).until(index::isInactivityRebuildArmed);
      } finally {
        release.countDown();
      }
      awaitRebuilt(index);
    });
  }

  /** The window of the late write has ended already when the build does: it must not wait for another one. */
  @Test
  void aWriteWhoseWindowEndedDuringTheBuildIsRebuiltRightAfterIt() throws Exception {
    final int lateWindowMs = 4_000;
    final LSMVectorIndex index = createIndex("Doc", WINDOW_MS);
    final CountDownLatch building = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    // Held once the build has read what it covers: the late write is for the next one
    index.graphBuilder().setAfterLiveSetReadForTest(() -> hold(building, release));
    final StallAwareStopwatch stopwatch;
    try {
      write("Doc", 50);
      assertThat(building.await(2, TimeUnit.MINUTES)).as("the build started").isTrue();
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, lateWindowMs);
      write("Doc", 1);
      Awaitility.await("the late window ends").atMost(SETTLE).pollInterval(Duration.ofMillis(10))
          .until(index.rebuildScheduler()::inactivityWindowEndedDuringBuildForTest);
      stopwatch = StallAwareStopwatch.start();
    } finally {
      release.countDown();
    }
    awaitRebuilt(index);
    stopwatch.assertGaveUpWithin(lateWindowMs / 2, "a rebuild right after the build from one a window later");
  }

  @Test
  void aTaskThatThrowsDoesNotStopTheOthers() throws Exception {
    final CountDownLatch fired = new CountDownLatch(4);
    for (int i = 0; i < 4; i++) {
      VectorInactivityScheduler.schedule(() -> {
        throw new IllegalStateException("task failed on purpose");
      }, 1);
      VectorInactivityScheduler.schedule(fired::countDown, 2);
    }
    assertThat(fired.await(2, TimeUnit.MINUTES)).isTrue();
  }

  @Test
  void anIndexRetiredBeforeTheBuildIsNotBuilt() {
    assertNotBuiltAfter(LSMVectorIndex::onSuperseded);
  }

  @Test
  void anIndexClosedBeforeTheBuildIsNotBuilt() {
    assertNotBuiltAfter(LSMVectorIndex::releaseBackgroundResources);
  }

  private void assertNotBuiltAfter(final Consumer<LSMVectorIndex> end) {
    final LSMVectorIndex index = createIndex("Doc", WINDOW_MS);
    final int permits = LSMVectorIndex.rebuildSemaphoreForTesting().availablePermits();
    final CountDownLatch retired = new CountDownLatch(1);
    index.rebuildScheduler().setBeforeInactivityBuildForTest(() -> {
      end.accept(index);
      retired.countDown();
    });
    write("Doc", 50);

    Awaitility.await("the build thread gives its permit back").atMost(SETTLE).until(
        () -> retired.getCount() == 0 && threads("VectorIndex-InactivityRebuild-" + index.getName()).isEmpty());
    assertThat(LSMVectorIndex.rebuildSemaphoreForTesting().availablePermits()).isEqualTo(permits);
    assertThat(index.getStats().get("mutationsSinceRebuild")).as("nothing was built").isEqualTo(50L);
    assertThat(index.isInactivityRebuildArmed()).isFalse();
  }

  @Test
  void aBuildThatFailsGivesItsPermitBack() {
    final LSMVectorIndex index = createIndex("Doc", WINDOW_MS);
    final int permits = LSMVectorIndex.rebuildSemaphoreForTesting().availablePermits();
    final CountDownLatch failed = new CountDownLatch(1);
    index.rebuildScheduler().setBeforeInactivityBuildForTest(() -> {
      failed.countDown();
      throw new IllegalStateException("build failed on purpose");
    });
    write("Doc", 50);

    Awaitility.await("the build thread ends").atMost(SETTLE).until(
        () -> failed.getCount() == 0 && threads("VectorIndex-InactivityRebuild-" + index.getName()).isEmpty());
    assertThat(LSMVectorIndex.rebuildSemaphoreForTesting().availablePermits()).isEqualTo(permits);

    index.rebuildScheduler().setBeforeInactivityBuildForTest(null);
    write("Doc", 1);
    awaitRebuilt(index);
  }

  private interface Body {
    void run() throws Exception;
  }

  private static void withOneMorePermit(final Body body) throws Exception {
    LSMVectorIndex.rebuildSemaphoreForTesting().release();
    try {
      body.run();
    } finally {
      LSMVectorIndex.rebuildSemaphoreForTesting().acquire();
    }
  }

  private static void hold(final CountDownLatch reached, final CountDownLatch release) {
    reached.countDown();
    try {
      release.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static List<Thread> threads(final String prefix) {
    return Thread.getAllStackTraces().keySet().stream().filter(thread -> thread.getName().startsWith(prefix)).toList();
  }

  private static void awaitRebuilt(final LSMVectorIndex index) {
    Awaitility.await("the inactivity rebuild covers every write").atMost(SETTLE).pollInterval(Duration.ofMillis(20))
        .untilAsserted(() -> assertThat(index.getStats().get("mutationsSinceRebuild")).isZero());
  }

  private LSMVectorIndex createIndex(final String type, final int windowMs) {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, windowMs);
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 1");
      database.command("sql", "CREATE PROPERTY " + type + ".vector ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON " + type + " (vector) LSM_VECTOR METADATA { dimensions: 4, similarity: 'EUCLIDEAN' }");
    });
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName(type + "[vector]")).getIndexesOnBuckets()[0];
  }

  private void write(final String type, final int count) {
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.newDocument(type).set("vector", new float[] { i, i + 1f, i + 2f, i + 3f }).save();
    });
  }
}
