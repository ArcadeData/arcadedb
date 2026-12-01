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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.StallAwareStopwatch;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Cutting delta segments out of the delta buffer of an LSM vector index (issue #13954): the buffer stays bounded under a steady
 * ingest, every vector id is held by exactly one of a published segment or the buffer, and a close in the middle of a cut leaves no
 * segment file behind.
 * <p>
 * Searches do not read segments yet, so the coverage is checked at the vector id level.
 */
@Tag("vector")
class VectorDeltaSegmentCutTest {
  private static final String   DB_PATH    = "target/test-databases/VectorDeltaSegmentCutTest";
  private static final int      DIMENSIONS = 16;
  private static final int      BATCH      = 50;
  private static final Duration SETTLE     = Duration.ofMinutes(2);

  private DatabaseFactory factory;
  private Database        database;
  private int             seed;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    factory = new DatabaseFactory(DB_PATH);
    database = factory.create();
    // No full rebuild may drain the buffer behind the test's back: nothing searches, and the inactivity timer is off
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 0);
    // No merge either: these tests count the segments the cuts publish
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 1_000);
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create()
          .createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"maxConnections\": 16, \"beamWidth\": 100}");
    });
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @Test
  void steadyIngestKeepsTheBufferBounded() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 500);
    final LSMVectorIndex index = index();

    final Set<RID> inserted = insert(5_000);
    awaitCutsSettled(index, 500);

    assertThat(index.getDeltaSizeForTest()).as("buffer once the cuts settled").isLessThanOrEqualTo(500 + BATCH);
    assertThat(index.getSegmentCountForTest()).as("published segments").isGreaterThanOrEqualTo(8);
    assertEveryIdCoveredOnce(index, inserted);
  }

  @Test
  void entriesAddedDuringACutStayInTheBuffer() {
    final LSMVectorIndex index = index();
    final Set<RID> duringCut = new HashSet<>();
    final AtomicBoolean hookRan = new AtomicBoolean();
    final AtomicReference<Throwable> hookFailure = new AtomicReference<>();
    index.setBeforeSegmentPublishForTest(() -> {
      if (!hookRan.compareAndSet(false, true))
        return;
      try {
        duringCut.addAll(insert(10));
      } catch (final Throwable t) {
        hookFailure.set(t);
      }
    });

    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 5_000);
    final Set<RID> inserted = insert(5_000);
    Awaitility.await().atMost(SETTLE).until(() -> hookRan.get() && !index.isSegmentCutInFlightForTest());

    assertThat(hookFailure.get()).as("the inserts the hook made").isNull();
    assertThat(index.getSegmentCountForTest()).isEqualTo(1);
    assertThat(index.segmentVectorIdsForTest()).hasSize(5_000);

    final Set<RID> buffered = new HashSet<>();
    for (final int id : index.deltaVectorIdsForTest())
      buffered.add(index.residentLocationsForTest().getRid(id));
    assertThat(buffered).as("what the buffer holds after the cut").isEqualTo(duringCut);

    final Set<RID> all = new HashSet<>(inserted);
    all.addAll(duringCut);
    assertEveryIdCoveredOnce(index, all);
  }

  @Test
  void segmentSizeZeroDisablesCuts() {
    final LSMVectorIndex index = index();
    insert(1_000);
    index.maybeCutSegment();

    assertThat(index.isSegmentCutInFlightForTest()).isFalse();
    assertThat(index.getSegmentCountForTest()).isZero();
    assertThat(index.getDeltaSizeForTest()).isEqualTo(1_000);
    assertThat(segmentFiles()).isEmpty();
  }

  @Test
  void statsReportSegments() {
    final int segmentSize = 100;
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, segmentSize);
    final LSMVectorIndex index = index();

    insert(2 * segmentSize + BATCH);
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
        .until(() -> !index.isSegmentCutInFlightForTest() && index.getSegmentCountForTest() == 2);

    final Map<String, Long> stats = index.getStats();
    assertThat(stats.get("segmentCount")).as("segments").isEqualTo(2L);
    assertThat(stats.get("segmentCuts")).as("cuts").isEqualTo(2L);
    assertThat(stats.get("segmentVectors")).as("vectors held by segments").isEqualTo(2L * segmentSize);
    assertThat(stats.get("segmentCutsSkipped")).as("cuts the build pool refused").isZero();
    assertThat(stats.get("segmentMerges")).as("merges").isZero();
  }

  @Test
  void closeDuringACutLeavesNoSegmentFile() {
    final LSMVectorIndex index = index();
    final AtomicReference<Throwable> hookFailure = new AtomicReference<>();
    final AtomicBoolean hookRan = new AtomicBoolean();
    index.setBeforeSegmentPublishForTest(() -> {
      if (!hookRan.compareAndSet(false, true))
        return;
      try {
        database.close();
      } catch (final Throwable t) {
        hookFailure.set(t);
      }
    });

    final List<String> severe = new CopyOnWriteArrayList<>();
    final Logger original = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new SevereCapture(severe, original));
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 100);
      insert(100);
      Awaitility.await().atMost(SETTLE).until(() -> hookRan.get() && !index.isSegmentCutInFlightForTest());
    } finally {
      LogManager.instance().setLogger(original);
    }

    assertThat(hookFailure.get()).as("the close the hook made").isNull();
    assertThat(database.isOpen()).isFalse();
    assertThat(index.getSegmentCountForTest()).isZero();
    assertThat(segmentFiles()).as("segment files left in the database directory").isEmpty();
    assertListedSegmentsAtMost(0);
    assertThat(severe).as("SEVERE log lines").isEmpty();
  }

  /**
   * A close does not wait for the graph build of a cut in flight (CI run 46609270998): the build only touches its own copies of the
   * vectors, and the cut finds the index invalid as soon as it leaves the build and deletes what it staged. Waiting for it held
   * close() for as long as the rest of the build took, up to the 10 s bound of the wait: on the 20,000-vector fixture of
   * {@code VectorRebuildLifecycleTest.DeferredCloseRebuild} the default segment size cuts as the corpus is written, and its close
   * waited out the build's non-cancellable cleanup.
   */
  @Test
  void closeDoesNotWaitForTheGraphBuildOfACut() throws InterruptedException {
    final LSMVectorIndex index = index();
    final CountDownLatch building = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    index.setDuringSegmentBuildForTest(() -> {
      building.countDown();
      try {
        release.await(1, TimeUnit.MINUTES);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });

    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 100);
      insert(100);
      assertThat(building.await(1, TimeUnit.MINUTES)).as("the cut reached its graph build").isTrue();

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      database.close();
      stopwatch.assertGaveUpWithin(5_000,
          "a close() that leaves the graph build of a cut behind from one that waits for the build to end (up to 10 s)");
    } finally {
      release.countDown();
      index.setDuringSegmentBuildForTest(null);
    }

    Awaitility.await().atMost(SETTLE).until(() -> !index.isSegmentCutInFlightForTest());
    assertThat(index.getSegmentCountForTest()).as("segments the abandoned cut published").isZero();
    assertThat(segmentFiles()).as("segment files left in the database directory").isEmpty();
    assertListedSegmentsAtMost(0);
  }

  @Test
  void dropDuringACutLeavesNoSegmentFile() {
    final LSMVectorIndex index = index();
    final AtomicReference<Throwable> hookFailure = new AtomicReference<>();
    final AtomicInteger hookCalls = new AtomicInteger();
    // The first cut publishes, the second drops the index between writing its files and publishing them
    index.setBeforeSegmentPublishForTest(() -> {
      if (hookCalls.incrementAndGet() != 2)
        return;
      try {
        database.command("sql", "DROP INDEX `Doc[embedding]`");
      } catch (final Throwable t) {
        hookFailure.set(t);
      }
    });

    final List<String> severe = new CopyOnWriteArrayList<>();
    final Logger original = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new SevereCapture(severe, original));
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 100);
      insert(200);
      Awaitility.await().atMost(SETTLE).until(() -> hookCalls.get() >= 2 && !index.isSegmentCutInFlightForTest());
    } finally {
      LogManager.instance().setLogger(original);
    }

    assertThat(hookFailure.get()).as("the drop the hook made").isNull();
    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();
    assertThat(segmentFiles()).as("segment files left in the database directory, the published one included").isEmpty();
    assertThat(severe).as("SEVERE log lines").isEmpty();
  }

  @Test
  void aFailedCutWaitsForTheBufferToGrowBeforeTheNextOne() {
    final LSMVectorIndex index = index();
    final AtomicBoolean fail = new AtomicBoolean(true);
    final AtomicInteger hookCalls = new AtomicInteger();
    index.setBeforeSegmentPublishForTest(() -> {
      hookCalls.incrementAndGet();
      if (fail.getAndSet(false))
        throw new IllegalStateException("cut failure injected by the test");
    });

    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 100);
    insert(100);
    Awaitility.await().atMost(SETTLE).until(() -> hookCalls.get() == 1 && !index.isSegmentCutInFlightForTest());
    assertThat(index.getSegmentCountForTest()).isZero();
    assertThat(segmentFiles()).as("files of the failed cut").isEmpty();
    assertListedSegmentsAtMost(0);

    // Below a tenth of a segment more: the next write does not start a cut, though nothing would make it fail now
    insertBatch(5);
    assertThat(index.isSegmentCutInFlightForTest()).isFalse();
    assertThat(hookCalls.get()).as("cuts attempted").isEqualTo(1);
    assertThat(index.getSegmentCountForTest()).isZero();

    // A tenth of a segment more: it retries, and succeeds
    insertBatch(5);
    Awaitility.await().atMost(SETTLE).until(() -> index.getSegmentCountForTest() == 1 && !index.isSegmentCutInFlightForTest());
    assertThat(hookCalls.get()).isEqualTo(2);
    assertThat(index.getDeltaSizeForTest()).isEqualTo(10);
  }

  @Test
  void loweringSegmentSizeCutsOneAtATime() throws Exception {
    final LSMVectorIndex index = index();
    final Set<RID> inserted = insert(2_000);
    assertThat(index.getDeltaSizeForTest()).isEqualTo(2_000);

    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 100);
    // Several writers at once, each write asking for a cut while the buffer is twenty times the new size
    final List<Thread> writers = new ArrayList<>();
    final Set<RID> written = Collections.synchronizedSet(new HashSet<>());
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    for (int w = 0; w < 4; w++) {
      final Thread writer = new Thread(() -> {
        try {
          for (int i = 0; i < 20; i++)
            written.addAll(insertBatch(1));
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      writers.add(writer);
      writer.start();
    }
    for (final Thread writer : writers)
      writer.join();
    assertThat(failure.get()).isNull();

    awaitCutsSettled(index, 100);

    assertThat(index.getMaxConcurrentSegmentCutsForTest()).as("cuts of this index running at once").isEqualTo(1);
    // The pool alone would also keep the cuts apart, by refusing the second one: what keeps the index from even asking is its
    // own in-flight flag, so no cut of it was ever refused
    assertThat(index.getStats().get("segmentCutsSkipped")).as("cuts of this index the build pool refused").isZero();
    assertThat(index.getSegmentCountForTest()).isGreaterThanOrEqualTo(20);
    assertThat(index.getDeltaSizeForTest()).isLessThan(100);
    inserted.addAll(written);
    assertEveryIdCoveredOnce(index, inserted);
  }

  /**
   * Entries whose vector cannot be read at the head of the buffer, as many as a segment holds: a cut skips past them and fills the
   * segment from the readable ones behind, and they stay in the buffer. A cut that took the first entries whatever they were found
   * nothing to cut there, every time.
   */
  @Test
  void unreadableEntriesAtTheHeadDoNotStallTheCuts() {
    final LSMVectorIndex index = index();
    final int[] unreadable = index.appendUnreadableDeltaEntriesForTest(100);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 100);

    final Set<RID> inserted = insert(200);
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
        .until(() -> !index.isSegmentCutInFlightForTest() && index.getSegmentCountForTest() == 2);

    assertThat(index.segmentVectorIdsForTest()).as("ids the segments hold").hasSize(200);
    final Set<RID> held = new HashSet<>();
    for (final int id : index.segmentVectorIdsForTest())
      held.add(index.residentLocationsForTest().getRid(id));
    assertThat(held).as("records the segments hold").isEqualTo(inserted);
    assertThat(index.deltaVectorIdsForTest()).as("what the buffer keeps").containsExactlyInAnyOrder(unreadable);
  }

  /**
   * A write that lands after the cut task found the buffer below the segment size, but before the task ended, finds the cut still in
   * flight and submits nothing. It is cut anyway, without waiting for another write: the index looks at its buffer once more when
   * the task ends.
   */
  @Test
  void aWriteInTheLastWindowOfACutIsCutWithoutAnotherWrite() {
    final LSMVectorIndex index = index();
    final AtomicBoolean hookRan = new AtomicBoolean();
    final AtomicReference<Throwable> hookFailure = new AtomicReference<>();
    index.setAfterSegmentCutsDrainedForTest(() -> {
      if (!hookRan.compareAndSet(false, true))
        return;
      try {
        insert(500);
      } catch (final Throwable t) {
        hookFailure.set(t);
      }
    });
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 500);
    insert(500);
    awaitCutsSettled(index, 500);
    index.setAfterSegmentCutsDrainedForTest(null);

    assertThat(hookRan.get()).as("the write in the window").isTrue();
    assertThat(hookFailure.get()).as("the inserts the hook made").isNull();
    assertThat(index.getSegmentCountForTest()).as("segments: the first cut and the one of the write in the window").isEqualTo(2);
    assertThat(index.getDeltaSizeForTest()).as("buffer").isZero();
  }

  /**
   * The build pool cannot start a worker (no native thread left): the cut's submission fails to the writer, and the "cut in flight"
   * flag is cleared, so the next write cuts as usual instead of never cutting this index again.
   */
  @Test
  void aSubmissionThatFailsLeavesNoCutInFlight() {
    final LSMVectorIndex index = index();
    insert(500);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 500);
    final LSMVectorIndexSegments.BuildPool broken = new LSMVectorIndexSegments.BuildPool(1, r -> {
      throw new OutOfMemoryError("unable to create native thread");
    });

    assertThat(catchThrowable(() -> index.maybeCutSegment(broken))).as("the submission's failure").isInstanceOf(OutOfMemoryError.class);
    assertThat(index.isSegmentCutInFlightForTest()).as("cut in flight after the failed submission").isFalse();

    index.maybeCutSegment();
    awaitCutsSettled(index, 500);
    assertThat(index.getSegmentCountForTest()).as("segments cut once a thread was there").isEqualTo(1);
  }

  private void awaitCutsSettled(final LSMVectorIndex index, final int segmentSize) {
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
        .until(() -> !index.isSegmentCutInFlightForTest() && index.getDeltaSizeForTest() < segmentSize);
  }

  /** Every inserted record has one vector id, held by exactly one of a published segment or the buffer. */
  private static void assertEveryIdCoveredOnce(final LSMVectorIndex index, final Set<RID> inserted) {
    final int[] segmentIds = index.segmentVectorIdsForTest();
    final int[] bufferIds = index.deltaVectorIdsForTest();

    final Set<Integer> seen = new HashSet<>();
    final Set<Integer> duplicated = new HashSet<>();
    final Set<RID> covered = new HashSet<>();
    for (final int[] ids : new int[][] { segmentIds, bufferIds })
      for (final int id : ids) {
        if (!seen.add(id))
          duplicated.add(id);
        covered.add(index.residentLocationsForTest().getRid(id));
      }

    assertThat(duplicated).as("vector ids held twice").isEmpty();
    assertThat(seen).as("vector ids held").hasSize(inserted.size());
    assertThat(covered).as("records held").isEqualTo(inserted);
  }

  private Set<RID> insert(final int count) {
    final Set<RID> rids = new HashSet<>();
    for (int done = 0; done < count; done += BATCH)
      rids.addAll(insertBatch(Math.min(BATCH, count - done)));
    return rids;
  }

  private Set<RID> insertBatch(final int count) {
    final Set<RID> rids = new HashSet<>();
    final float[][] vectors = new float[count][];
    synchronized (this) {
      for (int i = 0; i < count; i++)
        vectors[i] = vector(seed++);
    }
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        rids.add(database.newDocument("Doc").set("embedding", vectors[i]).save().getIdentity());
    });
    return rids;
  }

  private LSMVectorIndex index() {
    final TypeIndex typeIndex = database.getSchema().getType("Doc").getPolymorphicIndexByProperties("embedding");
    return (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
  }

  /**
   * The segment graph and id files in the database directory, staged ones included. Not the segment list, which the first cut
   * writes (empty) before it stages any file: see {@link #assertListedSegmentsAtMost}.
   */
  private static List<String> segmentFiles() {
    final List<String> found = new ArrayList<>();
    final File[] files = new File(DB_PATH).listFiles();
    if (files != null)
      for (final File file : files) {
        final String name = file.getName();
        if (name.contains("." + LSMVectorIndexSegmentFile.GRAPH_EXT) && !name.endsWith("." + LSMVectorIndexSegmentList.FILE_EXT)
            && !name.endsWith("." + LSMVectorIndexSegmentList.FILE_EXT + ".tmp"))
          found.add(name);
      }
    return found;
  }

  /** The segment list in the database directory, if any, names no more than {@code max} segments. */
  private static void assertListedSegmentsAtMost(final int max) {
    final File[] lists = new File(DB_PATH).listFiles((dir, name) -> name.endsWith("." + LSMVectorIndexSegmentList.FILE_EXT));
    if (lists == null)
      return;
    for (final File list : lists) {
      final String path = list.getAbsolutePath();
      final LSMVectorIndexSegmentList.Content content = new LSMVectorIndexSegmentList(
          path.substring(0, path.length() - LSMVectorIndexSegmentList.FILE_EXT.length() - 1)).read();
      assertThat(content).as("segment list %s", list.getName()).isNotNull();
      assertThat(content.entries()).as("segments listed by %s", list.getName()).hasSizeLessThanOrEqualTo(max);
    }
  }

  private static float[] vector(final long seed) {
    final Random random = new Random(seed);
    final float[] vector = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      vector[i] = (float) random.nextGaussian();
    return vector;
  }

  /** Passes everything on, and records the SEVERE lines. */
  private static final class SevereCapture implements Logger {
    private final List<String> captured;
    private final Logger       delegate;

    SevereCapture(final List<String> captured, final Logger delegate) {
      this.captured = captured;
      this.delegate = delegate;
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      if (level == Level.SEVERE)
        captured.add(message);
      delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
          arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      if (level == Level.SEVERE)
        captured.add(message);
      delegate.log(requester, level, message, exception, context, args);
    }

    @Override
    public void flush() {
      delegate.flush();
    }
  }
}
