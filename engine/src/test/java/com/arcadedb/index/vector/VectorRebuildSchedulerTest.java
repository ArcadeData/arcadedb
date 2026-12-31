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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.VectorRebuildPolicyTest.IndexLogCapture;
import com.arcadedb.utility.FileUtils;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins how the background graph builds of a vector index are started and stopped: the async rebuild starts inside the index
 * monitor and only once at a time, the inactivity timer is armed and cancelled inside the same monitor and re-arms when it
 * fires early, a release ends a paused async rebuild and gives its permit back, and the threads keep their names, daemon
 * flags and logger. Moving the scheduling out of {@link LSMVectorIndex} (#15592, step 5) must not change any of it.
 */
@Tag("vector")
class VectorRebuildSchedulerTest extends TestHelper {
  private static final int      DIMENSIONS = 16;
  /** Above {@code ASYNC_REBUILD_MIN_GRAPH_SIZE}, so a rebuild runs on the async thread. */
  private static final int      LARGE      = 1_200;
  /** Convergence bounds, not latency bounds: only a run that already failed waits this long. */
  private static final Duration CONVERGES  = Duration.ofSeconds(30);
  private static final Duration BUILDS     = Duration.ofMinutes(2);
  /** Checks run while the graph is released and put back; each is a few field reads. */
  private static final int      CHECKS_UNDER_RELEASE = 20_000_000;

  private final Random               random  = new Random(15592);
  private final List<LSMVectorIndex> touched = new ArrayList<>();

  @BeforeEach
  void noUnplannedBuild() {
    assertThat(GlobalConfiguration.VECTOR_INDEX_MAX_CONCURRENT_REBUILDS.getValueAsInteger())
        .as("precondition: the permit assertions below assume one JVM-wide rebuild permit").isEqualTo(1);
    configure(database);
  }

  @AfterEach
  void noBuildLeftBehind() {
    for (final LSMVectorIndex index : touched) {
      index.graphBuilder().setAfterBuildPoolTakenForTest(null);
      Awaitility.await("the rebuild of " + index.getName() + " ends").atMost(BUILDS)
          .untilAsserted(() -> assertThat(index.getStats().get("asyncRebuildInProgress")).isZero());
    }
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void anAsyncRebuildStartsInsideTheIndexMonitor() throws Exception {
    final LSMVectorIndex index = index(database, LARGE);
    final long builds = stat(index, "graphRebuildCount");
    insert(database, 10);

    final AtomicReference<Integer> found = new AtomicReference<>();
    final Thread searcher = new Thread(() -> found.set(index.findNeighborsFromVector(query(), 5).size()), "test-searcher");
    try (final IndexLogCapture log = new IndexLogCapture()) {
      synchronized (index) {
        searcher.start();
        // The search waits for the index monitor to start the rebuild
        awaitBlockedIn(searcher, "startAsyncGraphRebuild");
        assertThat(liveThreads("VectorIndex-AsyncRebuild-" + index.getName())).isEmpty();
        assertThat(stat(index, "asyncRebuildInProgress")).isZero();
      }
      searcher.join(BUILDS.toMillis());

      assertThat(found.get()).as("the search is answered from the current graph").isPositive();
      Awaitility.await().atMost(BUILDS).untilAsserted(() -> {
        assertThat(stat(index, "graphRebuildCount")).isEqualTo(builds + 1);
        assertThat(stat(index, "asyncRebuildInProgress")).isZero();
      });
      assertThat(log.levelsOf("Starting async graph rebuild")).containsExactly(Level.INFO);
    }
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aSecondStartWhileARebuildRunsStartsNothing() throws Exception {
    final LSMVectorIndex index = index(database, LARGE);
    final long builds = stat(index, "graphRebuildCount");
    try (final IndexLogCapture log = new IndexLogCapture(); final PausedBuild build = new PausedBuild(true)) {
      index.graphBuilder().setAfterBuildPoolTakenForTest(build);
      index.rebuildScheduler().startAsyncGraphRebuild();
      assertThat(build.awaitReached(BUILDS)).as("the async rebuild reaches the build").isTrue();

      for (int i = 0; i < 3; i++)
        index.rebuildScheduler().startAsyncGraphRebuild();

      assertThat(liveThreads("VectorIndex-AsyncRebuild-" + index.getName())).hasSize(1);
      assertThat(log.levelsOf("Starting async graph rebuild")).hasSize(1);
      assertThat(stat(index, "asyncRebuildInProgress")).isEqualTo(1L);
      assertThat(LSMVectorIndexTestAccess.rebuildSemaphore().availablePermits()).isZero();
    }
    Awaitility.await().atMost(BUILDS).untilAsserted(() -> {
      assertThat(stat(index, "asyncRebuildInProgress")).isZero();
      assertThat(LSMVectorIndexTestAccess.rebuildSemaphore().availablePermits()).isEqualTo(1);
      assertThat(stat(index, "graphRebuildCount")).isEqualTo(builds + 1);
    });
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void anInactivityArmWaitsForTheIndexMonitor() throws Exception {
    final LSMVectorIndex index = index(database, LARGE);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 60_000);
    assertThat(index.isInactivityRebuildArmed()).as("precondition").isFalse();

    final Thread writer = new Thread(() -> insert(database, 1), "test-writer");
    synchronized (index) {
      writer.start();
      awaitBlockedIn(writer, "armInactivityRebuild");
      assertThat(index.isInactivityRebuildArmed()).isFalse();
    }
    writer.join(BUILDS.toMillis());
    assertThat(index.isInactivityRebuildArmed()).isTrue();
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void cancellingTheInactivityTimerWaitsForTheIndexMonitor(final TestInfo testInfo) throws Exception {
    withOwnDatabase(testInfo, db -> {
      final LSMVectorIndex index = index(db, 200);
      db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 60_000);
      insert(db, 1);
      assertThat(index.isInactivityRebuildArmed()).as("precondition").isTrue();

      final Thread releaser = new Thread(index::releaseBackgroundResources, "test-releaser");
      synchronized (index) {
        releaser.start();
        awaitBlockedIn(releaser, "cancelInactivityRebuildTimer");
        assertThat(index.isInactivityRebuildArmed()).isTrue();
      }
      releaser.join(BUILDS.toMillis());
      assertThat(index.isInactivityRebuildArmed()).isFalse();
    });
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void closingEndsAPausedAsyncRebuildAndGivesItsPermitBack(final TestInfo testInfo) throws Exception {
    withOwnDatabase(testInfo, db -> {
      final LSMVectorIndex index = index(db, LARGE);
      try (final PausedBuild build = new PausedBuild(true)) {
        index.graphBuilder().setAfterBuildPoolTakenForTest(build);
        insert(db, 10);
        index.findNeighborsFromVector(query(), 5);
        assertThat(build.awaitReached(BUILDS)).as("the search started the async rebuild").isTrue();

        try (final IndexLogCapture log = new IndexLogCapture()) {
          // What a close and a drop call: the flush a close runs first is not what is pinned here
          index.releaseBackgroundResources();

          assertThat(liveThreads("VectorIndex-AsyncRebuild-" + index.getName())).isEmpty();
          assertThat(LSMVectorIndexTestAccess.rebuildSemaphore().availablePermits()).isEqualTo(1);
          assertThat(log.levelsOf("Async graph rebuild cancelled for index")).containsExactly(Level.INFO);
          assertThat(log.levelsOf("did not terminate")).isEmpty();
        }
        assertThat(build.threadName()).isEqualTo("VectorIndex-AsyncRebuild-" + index.getName());
        assertThat(build.daemon()).isTrue();
      }
    });
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aTaskThatFiresEarlyReArmsForTheRestOfTheWindow() throws Exception {
    final LSMVectorIndex index = index(database, 200);
    final long builds = stat(index, "graphRebuildCount");
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 10_000);
    try (final IndexLogCapture log = new IndexLogCapture()) {
      insert(database, 1);
      assertThat(index.rebuildScheduler().armedInactivityTaskForTest()).as("precondition: the first write arms the timer").isNotNull();
      // Arranges the order only: the second write lands a second into a ten-second window, so the task fires early. Only a
      // stall of nine seconds between the two writes would let the first window end on its own
      Thread.sleep(1_000);
      insert(database, 1);

      Awaitility.await("the task re-armed for the rest of the window rebuilds").atMost(BUILDS).untilAsserted(() -> {
        assertThat(stat(index, "graphRebuildCount")).isEqualTo(builds + 1);
        // The rebuild drains the delta except the vectors its graph left unreachable, served from it (#7190, #15718)
        assertThat(stat(index, "deltaVectorsCount")).isEqualTo(stat(index, "unreachableGraphNodes"));
      });
      assertThat(log.levelsOf("Inactivity timeout expired")).containsExactly(Level.INFO);
    }
  }

  /**
   * A search must not fail because a build released the resident graph while the search decided whether to rebuild it (issue
   * #15710). Two writers set the graph to {@code null}, a build making heap room and the publish of an emptied index, and the
   * search side holds no index lock when it reads it. The releaser below holds the graph at {@code null} only for the instant
   * between two writes, so a check that reads the graph twice is caught between them; one that reads it once cannot be. It
   * calls the size check alone, not the whole of {@code rebuildGraphBeforeSearch}: a check that sees no graph starts a build,
   * and a build relies on the locks the real writers hold and this releaser does not.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aGraphReleasedUnderTheSearchCheckFailsNoSearch() throws Exception {
    final LSMVectorIndex index = index(database, LARGE);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
    insert(database, 1);
    final ImmutableGraphIndex graph = index.getGraphIndex();
    assertThat(graph).as("precondition: a resident graph").isNotNull();
    assertThat(graph.size()).as("precondition: above the async threshold, so a present graph starts no build")
        .isGreaterThanOrEqualTo(LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE);

    final AtomicBoolean stop = new AtomicBoolean();
    final Thread releaser = new Thread(() -> {
      while (!stop.get()) {
        index.setGraphIndexForTest(null);
        index.setGraphIndexForTest(graph);
        for (int i = 0; i < 32; i++)
          Thread.onSpinWait();
      }
    }, "test-releaser");
    releaser.setDaemon(true);
    NullPointerException failure = null;
    releaser.start();
    try {
      for (int i = 0; i < CHECKS_UNDER_RELEASE && failure == null; i++) {
        try {
          index.rebuildScheduler().residentGraphIsSmall();
        } catch (final NullPointerException e) {
          failure = e;
        }
      }
    } finally {
      stop.set(true);
      releaser.join();
      index.setGraphIndexForTest(graph);
    }
    assertThat(failure).as("a graph released under the check must not fail the search").isNull();
  }

  /**
   * A build hook that records the thread the build runs on and, when asked to, holds the build until it is closed. Holding it
   * keeps the permit and the build lock where the build put them.
   */
  static final class PausedBuild implements Runnable, AutoCloseable {
    private final    boolean        pause;
    private final    CountDownLatch reached = new CountDownLatch(1);
    private final    CountDownLatch release = new CountDownLatch(1);
    private volatile String         threadName;
    private volatile boolean        daemon;

    PausedBuild(final boolean pause) {
      this.pause = pause;
    }

    @Override
    public void run() {
      threadName = Thread.currentThread().getName();
      daemon = Thread.currentThread().isDaemon();
      reached.countDown();
      if (!pause)
        return;
      try {
        release.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new CancellationException("interrupted while paused");
      }
    }

    boolean awaitReached(final Duration timeout) throws InterruptedException {
      return reached.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    String threadName() {
      return threadName;
    }

    boolean daemon() {
      return daemon;
    }

    @Override
    public void close() {
      release.countDown();
    }
  }

  /** The live threads named {@code name}. */
  static Set<Thread> liveThreads(final String name) {
    return Thread.getAllStackTraces().keySet().stream().filter(t -> t.isAlive() && name.equals(t.getName())).collect(Collectors.toSet());
  }

  /**
   * Waits until {@code thread} is blocked on a monitor inside {@code method}. One condition, so a thread that passes through BLOCKED
   * on some other monitor on its way there does not satisfy it.
   */
  private static void awaitBlockedIn(final Thread thread, final String method) {
    Awaitility.await(thread.getName() + " is blocked in " + method).atMost(CONVERGES).pollInterval(Duration.ofMillis(10))
        .until(() -> thread.getState() == Thread.State.BLOCKED && Arrays.stream(thread.getStackTrace())
            .anyMatch(frame -> frame.getMethodName().equals(method)));
  }

  private interface DatabaseBody {
    void run(Database db) throws Exception;
  }

  private void withOwnDatabase(final TestInfo testInfo, final DatabaseBody body) throws Exception {
    final String path = "target/databases/VectorRebuildSchedulerTest-" + testInfo.getTestMethod().orElseThrow().getName();
    FileUtils.deleteRecursively(new File(path));
    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      final Database db = factory.create();
      try {
        configure(db);
        body.run(db);
      } finally {
        db.drop();
      }
    }
  }

  private static void configure(final Database db) {
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0f);
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0f);
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 10);
  }

  private LSMVectorIndex index(final Database db, final int records) {
    db.transaction(() -> {
      db.command("sql", "CREATE VERTEX TYPE V BUCKETS 1");
      db.command("sql", "CREATE PROPERTY V.emb ARRAY_OF_FLOATS");
      db.command("sql", "CREATE INDEX ON V (emb) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS + ", \"similarity\": \"COSINE\" }");
    });
    db.transaction(() -> {
      for (int i = 0; i < records; i++)
        db.newVertex("V").set("emb", randomVector()).save();
    });
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) db.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();
    touched.add(index);
    return index;
  }

  private void insert(final Database db, final int count) {
    for (int i = 0; i < count; i++)
      db.transaction(() -> db.newVertex("V").set("emb", randomVector()).save());
  }

  private float[] randomVector() {
    synchronized (random) {
      final float[] v = new float[DIMENSIONS];
      for (int d = 0; d < DIMENSIONS; d++)
        v[d] = random.nextFloat() * 2 - 1;
      return v;
    }
  }

  private static float[] query() {
    final Random seeded = new Random(42);
    final float[] v = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      v[d] = seeded.nextFloat() * 2 - 1;
    return v;
  }

  private static long stat(final LSMVectorIndex index, final String key) {
    final Long value = index.getStats().get(key);
    assertThat(value).as("stat " + key).isNotNull();
    return value;
  }
}
