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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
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

/**
 * The full rebuild absorbs the delta segments its new main graph covers, and segments past {@code maxSegments} are merged
 * (issue #13954).
 * <p>
 * "Covered" is "present in the new main graph's ordinal map, at a reachable ordinal": a segment is dropped only when every id it holds is
 * covered or dead,
 * so a live id the build missed (a commit between its phases while the pages were read) stays searchable from its segment.
 */
@Tag("vector")
class VectorDeltaSegmentRebuildTest {
  // Each test invocation gets a directory of its own under it, so a writer a test leaves running keeps its fixture: no later setUp()
  // deletes it
  private static final String            DB_BASE_PATH = "target/test-databases/VectorDeltaSegmentRebuildTest";
  private static final AtomicInteger     INVOCATIONS  = new AtomicInteger();
  private static final int               DIMENSIONS = 16;
  private static final int               BASE       = 200;
  private static final int               BATCH      = 50;
  private static final int               EF_SEARCH  = 400;
  private static final int               K          = 10;
  private static final Duration          SETTLE     = Duration.ofMinutes(3);
  private static final VectorTypeSupport VTS        = VectorizationProvider.getInstance().getVectorTypeSupport();

  private final Map<RID, float[]> vectors = new LinkedHashMap<>();
  // Set when a writer a hook started outlived its join: insert() stops between batches
  private final AtomicBoolean     cancelWriters = new AtomicBoolean();
  // A writer still running after its cancellation: the teardown leaves the database to it rather than drop it from under it
  private volatile Thread         strandedWriter;
  private       String            dbPath;
  private       DatabaseFactory   factory;
  private       Database          database;
  private       int               seed;

  @BeforeEach
  void setUp(final TestInfo testInfo) {
    dbPath = DB_BASE_PATH + "/" + testInfo.getTestMethod().map(Method::getName).orElse("test") + "-" + INVOCATIONS.incrementAndGet();
    FileUtils.deleteRecursively(new File(dbPath));
    factory = new DatabaseFactory(dbPath);
    database = factory.create();
    // No full rebuild may run behind the test's back: each one is started by the test
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 0);
    // No merge either, unless the test asks for one
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 1_000);
  }

  @AfterEach
  void tearDown() {
    final Thread stranded = strandedWriter;
    if (stranded != null && stranded.isAlive()) {
      // Not dropped under a live transaction. Failed loudly, with where the writer is stuck, rather than skipped: the next test of the
      // class would start on the same path next to it, and a quiet skip turns one red test into several confusing ones
      final AssertionError error = new AssertionError("thread " + stranded.getName()
          + " still running after its cleanup wait: database left in place at " + dbPath);
      error.setStackTrace(stranded.getStackTrace());
      throw error;
    }
    if (database != null && database.isOpen())
      database.drop();
    FileUtils.deleteRecursively(new File(dbPath));
  }

  @Test
  void rebuildDropsFullyCoveredSegments() {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
    insert(800);
    awaitCutsSettled(index, 200);
    assertThat(index.getSegmentCountForTest()).as("segments before the rebuild").isEqualTo(4);
    assertThat(segmentFiles()).as("segment files before the rebuild").hasSize(8);
    final int[] segmentIds = index.segmentVectorIdsForTest();
    final double recallBefore = recall(index, 20);

    index.buildVectorGraphNow();

    final int kept = assertOnlySegmentsHoldingAnOrphanStay(index);
    assertThat(stat(index, "segmentsDroppedByRebuild")).isEqualTo(4L - kept);
    assertThat(index.getStats().get("graphNodeCount")).as("main graph").isEqualTo((long) (BASE + 800));
    assertThat(recall(index, 20)).as("recall after the rebuild").isGreaterThanOrEqualTo(recallBefore - 0.01);

    // A search that rescores a row it once read from a segment (PQ, by vector id) reads the vector from its page: still there
    for (final int id : segmentIds) {
      final RID rid = index.residentLocationsForTest().getRid(id);
      assertThat(rid).as("record of vector id %d", id).isNotNull();
      assertThat(index.readPersistedVectorArray(id)).as("vector id %d read from its page", id).containsExactly(vectors.get(rid));
    }
  }

  @Test
  void rebuildRacingCutsLosesAndDuplicatesNothing() {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
    insert(800);
    awaitCutsSettled(index, 200);
    final Set<Integer> cutBefore = new HashSet<>();
    for (final int id : index.segmentVectorIdsForTest())
      cutBefore.add(id);

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicReference<Thread> writerRef = new AtomicReference<>();
    index.setAfterLiveSetReadForTest(() -> {
      final Thread writer = new Thread(() -> {
        try {
          insert(1_000);
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      writerRef.set(writer);
      writer.start();
      try {
        // Bounded: a writer stuck behind the build that waits here would hang the test instead of failing it
        writer.join(TimeUnit.MINUTES.toMillis(2));
        if (writer.isAlive())
          throw new AssertionError("the writer did not finish within 2 minutes");
        // The segments are cut while the rebuild waits to publish
        awaitCutsSettled(index, 200);
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    try {
      index.buildVectorGraphNow();
    } finally {
      index.setAfterLiveSetReadForTest(null);
      joinWriter(writerRef);
    }
    assertThat(failure.get()).as("the writes made during the rebuild").isNull();

    final int[] after = index.segmentVectorIdsForTest();
    assertThat(after).as("ids the segments cut during the rebuild hold").hasSizeGreaterThanOrEqualTo(800);
    // The segments cut before the rebuild are gone, but one holding a vector the new graph orphaned (at most one per orphan)
    int stillHeld = 0;
    for (final int id : after)
      if (cutBefore.contains(id))
        stillHeld++;
    assertThat((long) stillHeld).as("ids of segments the rebuild covered still held").isLessThanOrEqualTo(
        200L * stat(index, "unreachableGraphNodes"));

    assertEveryRecordFoundOnce(index);
  }

  /**
   * Writes the rebuild did not read, all cut into segments before it publishes: its buffer is empty, but the segments hold rows its
   * graph lacks, so the graph stays MUTABLE (the next search past the threshold, or the close, rebuilds them in) rather than turning
   * IMMUTABLE with work pending. Also when the graph is swapped for its on-disk form afterwards.
   */
  @Test
  void aRebuildWhoseMissedWritesWereCutIntoSegmentsStaysMutable() throws Exception {
    rebuildWithItsMissedWritesCut("");
  }

  @Test
  void aRebuildReloadedFromDiskWhoseMissedWritesWereCutStaysMutable() throws Exception {
    rebuildWithItsMissedWritesCut(", \"storeVectorsInGraph\": true");
  }

  private void rebuildWithItsMissedWritesCut(final String extra) throws Exception {
    final boolean onDisk = !extra.isEmpty();
    final LSMVectorIndex index = createIndex("COSINE", extra);
    buildMainGraph(index);
    // The on-disk arm is the swap of the published graph for its on-disk form: recorded, so a skipped or failed swap fails the test
    final AtomicInteger swaps = new AtomicInteger();
    index.setBeforeOnDiskGraphSwapForTest(swaps::incrementAndGet);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicReference<Thread> writerRef = new AtomicReference<>();
    final AtomicInteger bufferedAtPublish = new AtomicInteger(-1);
    index.setAfterLiveSetReadForTest(() -> {
      final Thread writer = new Thread(() -> {
        try {
          insert(1_000);
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      writerRef.set(writer);
      writer.start();
      try {
        // Bounded: a writer stuck behind the build that waits here would hang the test instead of failing it
        writer.join(TimeUnit.MINUTES.toMillis(2));
        if (writer.isAlive())
          throw new AssertionError("the writer did not finish within 2 minutes");
        awaitCutsSettled(index, 200);
        bufferedAtPublish.set(index.getDeltaSizeForTest());
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    try {
      index.buildVectorGraphNow();
    } finally {
      index.setAfterLiveSetReadForTest(null);
      index.setBeforeOnDiskGraphSwapForTest(null);
      joinWriter(writerRef);
    }
    assertThat(failure.get()).as("the writes made during the rebuild").isNull();
    assertThat(bufferedAtPublish.get()).as("buffer as the rebuild publishes: every missed write was cut").isZero();
    assertThat(index.getSegmentCountForTest()).as("segments holding the missed writes").isGreaterThanOrEqualTo(5);
    assertThat(stat(index, "graphNodeCount")).as("main graph, the missed writes left out").isEqualTo(BASE);
    if (onDisk) {
      assertThat(swaps.get()).as("swaps of the rebuilt graph for its on-disk form").isEqualTo(1);
      assertThat(index.getGraphIndex()).as("graph form published by the swap").isInstanceOf(OnDiskGraphIndex.class);
    } else
      assertThat(swaps.get()).as("swaps of an in-memory index").isZero();
    // MUTABLE in both arms: the swap promotes to IMMUTABLE only when no segment holds a row the graph lacks, and here the segments
    // hold every missed write
    assertThat(stat(index, "graphState")).as("graph state after the rebuild (2 = MUTABLE)").isEqualTo(2L);
    assertEveryRecordFoundOnce(index);
  }

  /**
   * The commit-window case: a commit replayed (id and location handed out, vector buffered), then a whole rebuild runs before the
   * commit writes its pages and record. The cut asked for while the commit is in flight leaves its vector in the buffer (an abort could
   * not take it back from a segment), so the build, which cannot read the record yet, still takes the vector from the buffer. Before
   * issue #13954's review the cut took it into a segment, the build missed it, and only the rule that keeps a segment holding an id
   * the new graph does not cover kept it searchable (that rule is pinned by anUnreachableOrdinalStaysServedByItsSegment).
   */
  @Test
  void aCommitInFlightDuringACutAndARebuildStaysSearchable() throws Exception {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    insert(199);

    final float[] missed = vector(-42);
    final AtomicReference<RID> missedRid = new AtomicReference<>();
    final CountDownLatch replayed = new CountDownLatch(1);
    final CountDownLatch pagesRead = new CountDownLatch(1);
    // Set when the test fails before the build reads the pages: the committer rolls back instead of completing
    final AtomicBoolean abort = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread committer = new Thread(() -> {
      try {
        database.begin();
        missedRid.set(database.newDocument("Doc").set("embedding", missed).save().getIdentity());
        final TransactionContext transaction = ((DatabaseInternal) database).getTransaction();
        final TransactionContext.TransactionPhase1 phase1 = transaction.commit1stPhase(true);
        replayed.countDown();
        if (!pagesRead.await(1, TimeUnit.MINUTES))
          throw new IllegalStateException("the rebuild did not read the pages");
        if (abort.get())
          database.rollback();
        else
          transaction.commit2ndPhase(phase1);
      } catch (final Throwable t) {
        failure.set(t);
        replayed.countDown();
      }
    });
    committer.start();
    // Everything after the start is in the scope that releases and joins the committer, so no failure sends the test into the teardown
    // while the committer still owns a phase-one transaction
    try {
      assertThat(replayed.await(1, TimeUnit.MINUTES)).isTrue();
      assertThat(failure.get()).isNull();
      assertThat(index.getDeltaSizeForTest()).as("the replayed vector is buffered").isEqualTo(200);

      // A cut while the commit is in flight: the replayed vector stays in the buffer, which leaves the cut a row short. Waited for by
      // its turn, not by the in-flight flag alone: a submission the pool refused clears the flag too, without the cut ever looking. And
      // not past the committer's end: a turn admitted after its wait expired would let the build below run with no commit in flight
      final AtomicInteger turns = new AtomicInteger();
      index.setAfterSegmentCutTurnForTest(turns::incrementAndGet);
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
      try {
        index.maybeCutSegment();
        Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
            .until(() -> failure.get() != null || (turns.get() >= 1 && !index.isSegmentCutInFlightForTest()));
        assertThat(failure.get()).as("the committer ended before the cut turn").isNull();
      } finally {
        index.setAfterSegmentCutTurnForTest(null);
      }
      assertThat(index.getSegmentCountForTest()).as("segments cut while the commit is in flight").isZero();
      final int missedId = index.residentLocationsForTest().getVectorIdsForRid(missedRid.get())[0];
      assertThat(index.deltaVectorIdsForTest()).as("the buffer, while the commit is in flight").contains(missedId).hasSize(200);

      // The whole build runs while the commit is between its phases: it cannot read the record, and takes the vector from the buffer.
      // The commit completes before the publish (the persist of the graph waits for the commit's file lock), and its conclusion asks
      // for the cut it held back
      index.setBeforeGraphPublishForTest(() -> {
        pagesRead.countDown();
        try {
          committer.join(TimeUnit.MINUTES.toMillis(1));
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      try {
        index.buildVectorGraphNow();
      } finally {
        index.setBeforeGraphPublishForTest(null);
      }
    } finally {
      // Not released by the build: roll the commit back rather than complete it
      if (pagesRead.getCount() > 0)
        abort.set(true);
      pagesRead.countDown();
      endTransactionOwner(committer);
    }
    assertThat(committer.isAlive()).isFalse();
    assertThat(failure.get()).isNull();
    vectors.put(missedRid.get(), missed);

    assertThat(index.getStats().get("graphNodeCount")).as("main graph, the vector of the commit in flight included")
        .isEqualTo((long) (BASE + 200));
    awaitCutsSettled(index, 200);
    // A segment stays only for a vector the new graph left unreachable
    assertOnlySegmentsHoldingAnOrphanStay(index);
    final List<Pair<RID, Float>> found = index.findNeighborsFromVector(missed, 1, EF_SEARCH);
    assertThat(found).hasSize(1);
    assertThat(found.getFirst().getFirst()).as("the record holding the query vector is the nearest").isEqualTo(missedRid.get());
    assertEveryRecordFoundOnce(index);
  }

  /**
   * A write counted before the rebuild's snapshot (so the publish pays its charge off) that the build could not read, and that a
   * cut moved into a segment: the publish keeps the graph MUTABLE and gives that write its charge back, so an inactivity rebuild
   * still folds it into the graph with no later write. Without the charge the counter read zero and nothing ever rebuilt it in. The
   * cut is let take the commit in flight (it no longer does), which is the shortest way to a segment holding a pre-snapshot id the
   * build missed.
   */
  @Test
  void aWriteCountedBeforeTheSnapshotThatTheGraphMissedKeepsItsCharge() throws Exception {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    insert(199);
    index.setSegmentCutTakesReplaysInFlightForTest(true);

    final float[] missed = vector(-43);
    final AtomicReference<RID> missedRid = new AtomicReference<>();
    final CountDownLatch replayed = new CountDownLatch(1);
    final CountDownLatch pagesRead = new CountDownLatch(1);
    final AtomicBoolean abort = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread committer = new Thread(() -> {
      try {
        database.begin();
        missedRid.set(database.newDocument("Doc").set("embedding", missed).save().getIdentity());
        final TransactionContext transaction = ((DatabaseInternal) database).getTransaction();
        final TransactionContext.TransactionPhase1 phase1 = transaction.commit1stPhase(true);
        replayed.countDown();
        if (!pagesRead.await(1, TimeUnit.MINUTES))
          throw new IllegalStateException("the rebuild did not read the pages");
        if (abort.get())
          database.rollback();
        else
          transaction.commit2ndPhase(phase1);
      } catch (final Throwable t) {
        failure.set(t);
        replayed.countDown();
      }
    });
    committer.start();
    try {
      assertThat(replayed.await(1, TimeUnit.MINUTES)).isTrue();
      assertThat(failure.get()).isNull();
      final int missedId = index.residentLocationsForTest().getVectorIdsForRid(missedRid.get())[0];

      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
      index.maybeCutSegment();
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
          .until(() -> !index.isSegmentCutInFlightForTest() && index.getSegmentCountForTest() == 1);
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 0);
      assertThat(index.segmentVectorIdsForTest()).as("the vector of the commit in flight, cut").contains(missedId);
      assertThat(index.getDeltaSizeForTest()).as("buffer after the cut").isZero();

      // The build reads the pages while the commit is in flight and finds the vector in neither them nor the buffer; the commit
      // completes before the publish
      index.setBeforeGraphPublishForTest(() -> {
        pagesRead.countDown();
        try {
          committer.join(TimeUnit.MINUTES.toMillis(1));
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      try {
        index.buildVectorGraphNow();
      } finally {
        index.setBeforeGraphPublishForTest(null);
      }
    } finally {
      if (pagesRead.getCount() > 0)
        abort.set(true);
      pagesRead.countDown();
      endTransactionOwner(committer);
    }
    assertThat(committer.isAlive()).as("the committer ended").isFalse();
    assertThat(failure.get()).as("the committer").isNull();
    vectors.put(missedRid.get(), missed);

    assertThat(stat(index, "graphNodeCount")).as("main graph, the vector of the commit in flight left out").isEqualTo(BASE + 199L);
    assertThat(stat(index, "graphState")).as("graph state after the rebuild (2 = MUTABLE)").isEqualTo(2L);
    assertThat(stat(index, "mutationsSinceRebuild")).as("charge kept for the write the graph missed").isEqualTo(1L);
    assertThat(index.inactivityRebuildIsWorthIt()).as("an inactivity rebuild would fold it in").isTrue();
    assertEveryRecordFoundOnce(index);
  }

  /**
   * The buffer half of the charge (issue #11962, no segment): an INT8 index reads its rows from the index pages, so a build that runs
   * while a commit is between its phases cannot read that commit's row and keeps the buffered vector. The publish keeps its charge and
   * the graph MUTABLE, so the vector is folded in by a later rebuild with no further write.
   */
  @Test
  void aCommitWindowEntryKeptInTheBufferKeepsItsCharge() throws Exception {
    final LSMVectorIndex index = createIndex("COSINE", ", \"quantization\": \"INT8\"");
    buildMainGraph(index);

    final float[] missed = vector(-44);
    final AtomicReference<RID> missedRid = new AtomicReference<>();
    final CountDownLatch replayed = new CountDownLatch(1);
    final CountDownLatch pagesRead = new CountDownLatch(1);
    final AtomicBoolean abort = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread committer = new Thread(() -> {
      try {
        database.begin();
        missedRid.set(database.newDocument("Doc").set("embedding", missed).save().getIdentity());
        final TransactionContext transaction = ((DatabaseInternal) database).getTransaction();
        final TransactionContext.TransactionPhase1 phase1 = transaction.commit1stPhase(true);
        replayed.countDown();
        if (!pagesRead.await(1, TimeUnit.MINUTES))
          throw new IllegalStateException("the rebuild did not read the pages");
        if (abort.get())
          database.rollback();
        else
          transaction.commit2ndPhase(phase1);
      } catch (final Throwable t) {
        failure.set(t);
        replayed.countDown();
      }
    });
    committer.start();
    try {
      assertThat(replayed.await(1, TimeUnit.MINUTES)).isTrue();
      assertThat(failure.get()).isNull();
      assertThat(index.getDeltaSizeForTest()).as("the replayed vector is buffered").isEqualTo(1);
      // The commit completes once the pages were read, before the publish (the persist of the graph waits for its file lock)
      index.setBeforeGraphPublishForTest(() -> {
        pagesRead.countDown();
        try {
          committer.join(TimeUnit.MINUTES.toMillis(1));
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      try {
        index.buildVectorGraphNow();
      } finally {
        index.setBeforeGraphPublishForTest(null);
      }
    } finally {
      if (pagesRead.getCount() > 0)
        abort.set(true);
      pagesRead.countDown();
      endTransactionOwner(committer);
    }
    assertThat(committer.isAlive()).as("the committer ended").isFalse();
    assertThat(failure.get()).as("the committer").isNull();
    vectors.put(missedRid.get(), missed);

    assertThat(stat(index, "graphNodeCount")).as("main graph, the row of the commit in flight left out").isEqualTo(BASE);
    assertThat(index.getDeltaSizeForTest()).as("the buffer keeps the vector").isEqualTo(1);
    assertThat(stat(index, "graphState")).as("graph state after the rebuild (2 = MUTABLE)").isEqualTo(2L);
    assertThat(stat(index, "mutationsSinceRebuild")).as("charge kept for the write the graph missed").isEqualTo(1L);
    assertEveryRecordFoundOnce(index);
  }

  /**
   * A vector no build can take (here a test seam stands in for a row that cannot be read) is charged by the first rebuild that misses
   * it, which asks for one inactivity rebuild, and not again: that rebuild misses it too, and charging it once more would rebuild this
   * small index every inactivity window, forever. The rebuild count stays flat across many windows after it.
   */
  @Test
  void aVectorNoBuildCanTakeDoesNotRebuildTheIndexEveryInactivityWindow() {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    insert(1);
    final int stuck = index.deltaVectorIdsForTest()[0];
    index.setForcedUnbuildableVectorIdsForTest(new int[] { stuck });
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 100);
      // Background maintenance held off across the build and the baseline reads: the timer the publish arms keeps re-arming instead of
      // rebuilding, so no inactivity rebuild can move the charge or the rebuild count before they are read, however long this thread
      // stalls. Lifting the suspension lets the armed timer (or, had it just stood down, the resume itself) start the rebuild
      index.suspendBackgroundMaintenance();
      final long afterFirst;
      try {
        index.buildVectorGraphNow();
        assertThat(stat(index, "mutationsSinceRebuild")).as("charge of the vector the first build missed").isEqualTo(1L);
        afterFirst = stat(index, "graphRebuildCount");
      } finally {
        index.resumeBackgroundMaintenance();
      }

      // The one inactivity rebuild the charge asks for
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(20)).until(() -> stat(index, "graphRebuildCount") > afterFirst);
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(20)).until(() -> stat(index, "mutationsSinceRebuild") == 0L);
      final long settled = stat(index, "graphRebuildCount");
      // Twenty windows and more with the count flat; the loop this guards against rebuilt once per window
      Awaitility.await().during(Duration.ofSeconds(2)).atMost(Duration.ofMinutes(1)).pollInterval(Duration.ofMillis(50))
          .until(() -> stat(index, "graphRebuildCount") == settled);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
      index.setForcedUnbuildableVectorIdsForTest(null);
    }
    assertThat(stat(index, "graphState")).as("graph state: the vector is still pending (2 = MUTABLE)").isEqualTo(2L);
    assertThat(index.deltaVectorIdsForTest()).as("the buffer still serves the vector").contains(stuck);
    assertEveryRecordFoundOnce(index);
  }

  /**
   * An ordinal of the new main graph that no search reaches is not covered: the segment holding its vector keeps serving it. One at
   * or past the rebuild's snapshot is not re-queued into the buffer (the trim is trusted to carry it, but a cut took it out), so its
   * segment is the only thing serving it; one below the snapshot is also re-queued, and the duplicate row is removed by RID. Neither
   * segment is dropped by the rebuild, and a merge carries both vectors on.
   */
  @Test
  void anUnreachableOrdinalStaysServedByItsSegment() {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
    insert(400);
    awaitCutsSettled(index, 200);
    assertThat(index.getSegmentCountForTest()).isEqualTo(2);
    final int belowSnapshot = index.segmentVectorIdsForTest()[17];

    // Committed after the pages were read: the build takes these records from the location index (the pages hold too few of the
    // records), with ids at or past its snapshot, while they are cut into segments
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Set<Integer> cutBefore = new HashSet<>();
    for (final int id : index.segmentVectorIdsForTest())
      cutBefore.add(id);
    final AtomicReference<Integer> pastSnapshot = new AtomicReference<>();
    final AtomicReference<Thread> writerRef = new AtomicReference<>();
    index.setAfterPagesParsedForTest(() -> {
      final Thread writer = new Thread(() -> {
        try {
          insert(1_000);
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      writerRef.set(writer);
      writer.start();
      try {
        // Bounded: a writer stuck behind the build that waits here would hang the test instead of failing it
        writer.join(TimeUnit.MINUTES.toMillis(2));
        if (writer.isAlive())
          throw new AssertionError("the writer did not finish within 2 minutes");
        awaitCutsSettled(index, 200);
        for (final int id : index.segmentVectorIdsForTest())
          if (!cutBefore.contains(id)) {
            pastSnapshot.set(id);
            break;
          }
        index.setForcedUnreachableVectorIdsForTest(new int[] { belowSnapshot, pastSnapshot.get() });
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    try {
      index.buildVectorGraphNow();
    } finally {
      index.setAfterPagesParsedForTest(null);
      index.setForcedUnreachableVectorIdsForTest(null);
      joinWriter(writerRef);
    }
    assertThat(failure.get()).as("the writes made during the rebuild").isNull();
    assertThat(index.getStats().get("graphNodeCount")).as("main graph, the records committed during the build included")
        .isEqualTo((long) (BASE + 1_400));
    // The two forced, plus whatever the build orphaned on its own
    final long unreachable = stat(index, "unreachableGraphNodes");
    assertThat(unreachable).as("unreachable ordinals of the new graph").isGreaterThanOrEqualTo(2L);

    // Kept: the segments holding an unreachable vector, and no other (every other id is covered)
    assertThat((long) index.getSegmentCountForTest()).as("segments the rebuild kept").isBetween(2L, unreachable);
    assertThat(index.segmentVectorIdsForTest()).contains(belowSnapshot, pastSnapshot.get());
    assertThat(index.deltaVectorIdsForTest()).as("the unreachable vector below the snapshot is re-queued").contains(belowSnapshot)
        .doesNotContain(pastSnapshot.get());
    assertFoundOnce(index, belowSnapshot);
    assertFoundOnce(index, pastSnapshot.get());

    // A merge of every segment keeps both
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 1);
    insert(200);
    awaitCutsSettled(index, 200);
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
        .until(() -> !index.isSegmentCutInFlightForTest() && index.getSegmentCountForTest() == 1);
    assertThat(stat(index, "segmentMerges")).isGreaterThan(0L);
    assertThat(index.segmentVectorIdsForTest()).as("the merged segment").contains(belowSnapshot, pastSnapshot.get());
    assertFoundOnce(index, belowSnapshot);
    assertFoundOnce(index, pastSnapshot.get());
    assertEveryRecordFoundOnce(index);
  }

  /**
   * A vector at an unreachable ordinal of the main graph, served by one segment alone. A transaction deletes its record, the replay
   * tombstones it, and a merge of that segment runs in the window: the merge reads the segment without it. The transaction aborts
   * before the merge publishes, so the vector is live again, and the merged segment no longer holds it. The abort has to put it back
   * where a search finds it, though the main map holds its id: an unreachable ordinal is no coverage.
   */
  @Test
  void anAbortedRemovalRacingAMergeLeavesTheVectorSearchable() throws Exception {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
    insert(200);
    awaitCutsSettled(index, 200);
    assertThat(index.getSegmentCountForTest()).isEqualTo(1);
    final int orphan = index.segmentVectorIdsForTest()[17];
    final RID orphanRid = index.residentLocationsForTest().getRid(orphan);

    // A rebuild whose graph leaves the id unreachable: its segment stays, and the re-queued buffer row is taken out, so the segment
    // is the only thing serving it
    index.setForcedUnreachableVectorIdsForTest(new int[] { orphan });
    try {
      index.buildVectorGraphNow();
    } finally {
      index.setForcedUnreachableVectorIdsForTest(null);
    }
    assertThat(index.segmentVectorIdsForTest()).contains(orphan);
    assertThat(index.takeDeltaEntryForTest(orphan)).as("the re-queued row of the unreachable id").isNotNull();
    assertThat(index.getDeltaSizeForTest()).isZero();
    assertFoundOnce(index, orphan);

    // One more buffered row: the cut of it is what starts the merge, of the new segment with the orphan's
    insert(1);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 1);

    final CountDownLatch replayed = new CountDownLatch(1);
    final CountDownLatch abort = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread remover = new Thread(() -> {
      try {
        database.begin();
        database.deleteRecord(orphanRid.asDocument());
        ((DatabaseInternal) database).getTransaction().commit1stPhase(true);
        replayed.countDown();
        if (!abort.await(1, TimeUnit.MINUTES))
          throw new IllegalStateException("the merge never reached its publish");
        database.rollback();
      } catch (final Throwable t) {
        failure.set(t);
        replayed.countDown();
      }
    });
    remover.start();
    assertThat(replayed.await(1, TimeUnit.MINUTES)).isTrue();
    assertThat(failure.get()).isNull();
    assertThat(index.residentLocationsForTest().isLive(orphan)).as("tombstoned by the replay").isFalse();

    final AtomicInteger hookCalls = new AtomicInteger();
    final AtomicBoolean removerOutlivedTheHook = new AtomicBoolean();
    index.setBeforeSegmentMergePublishForTest(() -> {
      if (hookCalls.incrementAndGet() != 1)
        return;
      // No further cut once this merge published: the id the abort may re-queue stays where the abort put it
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 0);
      abort.countDown();
      try {
        remover.join(TimeUnit.MINUTES.toMillis(1));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      // The merge must publish after the rollback settled, never before: a hook whose wait timed out fails the merge instead
      if (remover.isAlive()) {
        removerOutlivedTheHook.set(true);
        throw new IllegalStateException("the removal did not settle before the merge's publish");
      }
    });
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 1);
      index.maybeCutSegment();
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
          .until(() -> hookCalls.get() >= 1 && !index.isSegmentCutInFlightForTest());
    } finally {
      index.setBeforeSegmentMergePublishForTest(null);
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 0);
      abort.countDown();
      endTransactionOwner(remover);
    }
    assertThat(removerOutlivedTheHook.get()).as("the remover was still running as the merge was about to publish").isFalse();
    assertThat(remover.isAlive()).as("the remover ended").isFalse();
    assertThat(failure.get()).as("the remover").isNull();
    assertThat(stat(index, "segmentMerges")).as("merges published").isEqualTo(1L);
    assertThat(index.residentLocationsForTest().isLive(orphan)).as("live again after the abort").isTrue();
    assertThat(index.segmentVectorIdsForTest()).as("the merged segment, read while the id was tombstoned").doesNotContain(orphan);
    // The forced ordinal is unreachable by declaration only (a walk may still reach it), so the search below cannot tell on its own:
    // what serves the id has to be the buffer, the only place left once no segment holds it
    assertThat(index.deltaVectorIdsForTest()).as("the abort re-queued the id no reachable ordinal serves").contains(orphan);

    assertFoundOnce(index, orphan);
  }

  /**
   * A schema reload retires an instance (onSuperseded) while a build it started may still run and publish. The segment files and
   * the list are its successor's by then: the retired instance's rebuild drops nothing. Driven on the retired instance alone, which
   * is what the guard reads: a successor opened on the same base would also open the same segment files.
   */
  @Test
  void aSupersededInstancesRebuildDropsNoSegment() {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
    insert(400);
    awaitCutsSettled(index, 200);
    assertThat(index.getSegmentCountForTest()).isEqualTo(2);

    index.onSuperseded();
    index.buildVectorGraphNow();

    assertThat(index.getStats().get("graphNodeCount")).as("the retired instance's rebuild").isEqualTo((long) (BASE + 400));
    assertThat(stat(index, "segmentsDroppedByRebuild")).isZero();
    // Closed by onSuperseded() (the successor loaded its own), never deleted
    assertThat(index.getSegmentCountForTest()).as("segments the retired instance still publishes").isZero();
    assertThat(segmentFiles()).as("the successor's segment files").hasSize(4);
    assertThat(segmentList().entries()).as("the successor's segment list").hasSize(2);
  }

  /** A full rebuild that drops a merge's segments between the merge's reads and its publish: the merge publishes nothing. */
  @Test
  void aMergeWhoseSegmentsARebuildDroppedPublishesNothing() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 2);
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger hookCalls = new AtomicInteger();
    index.setBeforeSegmentMergePublishForTest(() -> {
      if (hookCalls.incrementAndGet() != 1)
        return;
      try {
        index.buildVectorGraphNow();
      } catch (final Throwable t) {
        failure.set(t);
      }
    });

    final List<String> logged = new CopyOnWriteArrayList<>();
    final Logger original = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new SevereCapture(logged, original));
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
      insert(600);
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
          .until(() -> hookCalls.get() >= 1 && !index.isSegmentCutInFlightForTest());
    } finally {
      LogManager.instance().setLogger(original);
      index.setBeforeSegmentMergePublishForTest(null);
    }

    assertThat(failure.get()).as("the rebuild the hook ran").isNull();
    // Stopped by the check that its segments are still published, not by a failure on segments a rebuild closed
    assertThat(logged).as("merge failures logged").noneMatch(line -> line.contains("Could not merge"));
    assertThat(stat(index, "segmentMerges")).as("merges published").isZero();
    // The merge's own files are gone with it
    assertOnlySegmentsHoldingAnOrphanStay(index);
    assertEveryRecordFoundOnce(index);
  }

  @Test
  void closeDuringAMergeLeavesOnlyTheListedSegments() {
    // What stood on disk when the close came: the scenario is a merge in flight over published segments, not two empty lists
    final AtomicInteger publishedAtClose = new AtomicInteger(-1);
    final AtomicInteger filesAtClose = new AtomicInteger(-1);
    final AtomicInteger listedAtClose = new AtomicInteger(-1);
    final LSMVectorIndex index = mergeInterruptedBy(() -> {
      publishedAtClose.set(index().getSegmentCountForTest());
      filesAtClose.set(segmentFiles().size());
      listedAtClose.set(segmentList().entries().size());
      database.close();
    });
    assertThat(publishedAtClose.get()).as("segments published when the merge was interrupted").isGreaterThanOrEqualTo(3);
    assertThat(listedAtClose.get()).as("segments listed when the merge was interrupted").isEqualTo(publishedAtClose.get());
    assertThat(filesAtClose.get()).as("segment files when the merge was interrupted: the listed ones and the merge's own")
        .isGreaterThan(2 * listedAtClose.get());
    assertThat(database.isOpen()).isFalse();
    assertThat(index.getSegmentCountForTest()).isZero();
    // The segments the list names stay for the next open (possibly none: the close may flush the index with a full rebuild, which
    // absorbs them); the merge's own files are gone
    final LSMVectorIndexSegmentList.Content listed = segmentList();
    assertThat(listed).as("the segment list").isNotNull();
    final List<String> expected = new ArrayList<>();
    for (final LSMVectorIndexSegmentList.Entry entry : listed.entries()) {
      expected.add(entry.number() + "." + LSMVectorIndexSegmentFile.GRAPH_EXT);
      expected.add(entry.number() + "." + LSMVectorIndexSegmentFile.IDS_EXT);
    }
    final List<String> found = new ArrayList<>();
    for (final String name : segmentFiles())
      found.add(name.substring(name.lastIndexOf('.', name.lastIndexOf('.') - 1) + 1));
    assertThat(found).as("segment files left in the database directory").containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void dropDuringAMergeLeavesNoSegmentFile() {
    final AtomicReference<String> base = new AtomicReference<>();
    mergeInterruptedBy(() -> {
      base.set(segmentListBase());
      database.command("sql", "DROP INDEX `Doc[embedding]`");
    });
    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();
    assertThat(segmentFiles()).as("segment files left in the database directory").isEmpty();
    // The numbers reserved for the dropped index's base are forgotten with it
    assertThat(base.get()).isNotNull();
    assertThat(LSMVectorIndexSegments.reserveNumber(base.get(), 0)).as("first number reserved on the dropped base").isZero();
  }

  /**
   * A cut whose every id a full rebuild covered between the cut's snapshot and its publish publishes no segment: its ids are only
   * drained from the buffer, the main graph serving them.
   */
  @Test
  void aCutTheRebuildCoveredPublishesNoSegment() {
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger hookCalls = new AtomicInteger();
    index.setBeforeSegmentPublishForTest(() -> {
      if (hookCalls.incrementAndGet() != 1)
        return;
      try {
        index.buildVectorGraphNow();
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
      insert(200);
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
          .until(() -> hookCalls.get() >= 1 && !index.isSegmentCutInFlightForTest());
    } finally {
      index.setBeforeSegmentPublishForTest(null);
    }

    assertThat(failure.get()).as("the rebuild the hook ran").isNull();
    assertThat(index.getStats().get("graphNodeCount")).isEqualTo((long) (BASE + 200));
    // Published only when the rebuild orphaned one of its vectors
    final int published = assertOnlySegmentsHoldingAnOrphanStay(index);
    assertThat(stat(index, "segmentCuts")).as("segments cut").isEqualTo((long) published);
    assertThat(index.getDeltaSizeForTest()).as("buffer").isZero();
    assertEveryRecordFoundOnce(index);
  }

  /** Three segments with maxSegments 2, and {@code interruption} run by the merge between writing its segment and publishing it. */
  private LSMVectorIndex mergeInterruptedBy(final Runnable interruption) {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 2);
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger hookCalls = new AtomicInteger();
    index.setBeforeSegmentMergePublishForTest(() -> {
      if (hookCalls.incrementAndGet() != 1)
        return;
      try {
        interruption.run();
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    final List<String> logged = new CopyOnWriteArrayList<>();
    final Logger original = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new SevereCapture(logged, original));
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
      insert(600);
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
          .until(() -> hookCalls.get() >= 1 && !index.isSegmentCutInFlightForTest());
    } finally {
      LogManager.instance().setLogger(original);
    }
    assertThat(failure.get()).as("the interruption the hook ran").isNull();
    assertThat(stat(index, "segmentMerges")).as("merges published").isZero();
    assertThat(logged).as("SEVERE log lines").noneMatch(line -> line.startsWith("SEVERE"));
    assertThat(logged).as("merge failures logged").noneMatch(line -> line.contains("Could not merge"));
    return index;
  }

  @Test
  void mergeKeepsTheCountBounded() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 4);
    final LSMVectorIndex index = createIndex("COSINE");
    buildMainGraph(index);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 200);
    insert(4_000);
    awaitCutsSettled(index, 200);

    assertThat(index.getSegmentCountForTest()).as("segments once the cuts and merges settled").isLessThanOrEqualTo(4);
    assertThat(stat(index, "segmentMerges")).as("merges").isGreaterThan(0L);
    assertThat(segmentFiles()).as("segment files: two per published segment").hasSize(2 * index.getSegmentCountForTest());
    assertThat(index.getStats().get("graphNodeCount")).as("main graph, not rebuilt").isEqualTo((long) BASE);

    // Every vector id is in exactly one of the main graph, a segment or the buffer
    final int[] segmentIds = index.segmentVectorIdsForTest();
    final int[] bufferIds = index.deltaVectorIdsForTest();
    final Set<Integer> held = new HashSet<>();
    for (final int[] ids : new int[][] { segmentIds, bufferIds })
      for (final int id : ids)
        assertThat(held.add(id)).as("vector id %d held once", id).isTrue();
    assertThat(held).as("vector ids held by segments and buffer").hasSize(4_000);

    assertThat(recall(index, 20)).as("recall@%d", K).isGreaterThanOrEqualTo(0.95);
  }

  /**
   * The acceptance bound of the spec: a main graph of 12,000 vectors and 8 segments of 11,000 answer within 2 points of recall of
   * one graph over all 100,000.
   */
  @ParameterizedTest
  @ValueSource(strings = { "COSINE", "EUCLIDEAN", "DOT_PRODUCT" })
  void recallWithEightSegmentsMatchesASingleGraph(final String similarity) {
    final int total = 100_000;
    final int mainSize = 12_000;
    final int dims = 64;
    final ClusteredVectorDataset dataset = ClusteredVectorDataset.generate(total, 100, dims, 200,
        ClusteredVectorDataset.defaultSpread(dims), 13954);
    final int[][] expected = dataset.exactNeighbors(K);

    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 8);
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create()
          .createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": " + dims
          + ", \"similarity\": \"" + similarity + "\"}");
    });
    final LSMVectorIndex index = index();
    final Map<RID, Integer> position = new HashMap<>(total * 2);
    insertDataset(dataset, 0, mainSize, position);
    index.buildVectorGraphNow();
    assertThat(index.getStats().get("graphNodeCount")).as("main graph").isEqualTo((long) mainSize);

    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 11_000);
    insertDataset(dataset, mainSize, total, position);
    awaitCutsSettled(index, 11_000);
    assertThat(index.getSegmentCountForTest()).as("segments").isEqualTo(8);
    assertThat(index.getDeltaSizeForTest()).as("buffered").isZero();
    assertThat(index.getStats().get("graphNodeCount")).as("main graph, not rebuilt").isEqualTo((long) mainSize);

    final double segmentedRecall = datasetRecall(index, dataset, expected, position);

    index.buildVectorGraphNow();
    // A segment holding a vector at an ordinal of the new graph no search reaches keeps serving it; every other one is gone
    assertThat((long) index.getSegmentCountForTest()).as("segments after the full rebuild")
        .isLessThanOrEqualTo(stat(index, "unreachableGraphNodes"));
    assertThat(index.getStats().get("graphNodeCount")).as("one graph").isEqualTo((long) total);
    // The baseline: one main graph over the whole corpus, plus whatever segment it kept for an ordinal it left unreachable (at most one
    // per such ordinal, asserted above): a few rows that the segmented answer also had, so it only makes the comparison stricter
    final double singleGraphRecall = datasetRecall(index, dataset, expected, position);

    assertThat(segmentedRecall).as("%s recall@%d with 8 segments, against %.4f for one main graph (and the segments it kept)",
            similarity, K, singleGraphRecall)
        .isGreaterThanOrEqualTo(singleGraphRecall - 0.02);
  }

  private void insertDataset(final ClusteredVectorDataset dataset, final int from, final int to, final Map<RID, Integer> position) {
    for (int start = from; start < to; start += 1_000) {
      final int end = Math.min(to, start + 1_000);
      final int first = start;
      database.transaction(() -> {
        for (int i = first; i < end; i++)
          position.put(database.newDocument("Doc").set("embedding", dataset.data[i]).save().getIdentity(), i);
      });
    }
  }

  private static double datasetRecall(final LSMVectorIndex index, final ClusteredVectorDataset dataset, final int[][] expected,
      final Map<RID, Integer> position) {
    double sum = 0;
    for (int q = 0; q < dataset.queries.length; q++) {
      final List<Pair<RID, Float>> found = index.findNeighborsFromVector(dataset.queries[q], K);
      final int[] actual = new int[found.size()];
      for (int i = 0; i < actual.length; i++)
        actual[i] = position.get(found.get(i).getFirst());
      sum += ClusteredVectorDataset.recall(expected[q], actual);
    }
    return sum / dataset.queries.length;
  }

  /**
   * After a rebuild, the segments left are only ones holding a vector at an ordinal of the new graph no search reaches, which a
   * build occasionally leaves on its own (issue #5615): at most one per such ordinal, two files each. Without one, none is left.
   *
   * @return the segments left
   */
  private int assertOnlySegmentsHoldingAnOrphanStay(final LSMVectorIndex index) {
    final int left = index.getSegmentCountForTest();
    assertThat((long) left).as("segments left by the rebuild").isLessThanOrEqualTo(stat(index, "unreachableGraphNodes"));
    assertThat(segmentFiles()).as("segment files left by the rebuild").hasSize(2 * left);
    return left;
  }

  private void assertFoundOnce(final LSMVectorIndex index, final int vectorId) {
    final RID rid = index.residentLocationsForTest().getRid(vectorId);
    assertThat(rid).as("record of vector id %d", vectorId).isNotNull();
    int seen = 0;
    for (final Pair<RID, Float> row : index.findNeighborsFromVector(vectors.get(rid), 5, EF_SEARCH))
      if (row.getFirst().equals(rid))
        seen++;
    assertThat(seen).as("times %s (vector id %d) is returned by the query of its own vector", rid, vectorId).isEqualTo(1);
  }

  /** Every written record is returned by the query of its own vector, exactly once. */
  private void assertEveryRecordFoundOnce(final LSMVectorIndex index) {
    for (final Map.Entry<RID, float[]> e : vectors.entrySet()) {
      final List<Pair<RID, Float>> found = index.findNeighborsFromVector(e.getValue(), 5, EF_SEARCH);
      int seen = 0;
      for (final Pair<RID, Float> row : found)
        if (row.getFirst().equals(e.getKey()))
          seen++;
      assertThat(seen).as("times %s is returned by the query of its own vector", e.getKey()).isEqualTo(1);
    }
  }

  private double recall(final LSMVectorIndex index, final int queries) {
    int hits = 0;
    for (int q = 0; q < queries; q++) {
      final float[] query = vector(1_000_000 + q);
      final Set<RID> expected = new HashSet<>(bruteForce(query, K));
      // Distinct rows: a record returned twice must not be credited twice
      final Set<RID> returned = new HashSet<>();
      for (final Pair<RID, Float> row : index.findNeighborsFromVector(query, K, EF_SEARCH))
        returned.add(row.getFirst());
      for (final RID rid : returned)
        if (expected.contains(rid))
          hits++;
    }
    return hits / (double) (queries * K);
  }

  private List<RID> bruteForce(final float[] query, final int k) {
    final List<Pair<RID, Float>> all = new ArrayList<>();
    for (final Map.Entry<RID, float[]> e : vectors.entrySet())
      all.add(new Pair<>(e.getKey(), VectorSimilarityFunction.COSINE.compare(VTS.createFloatVector(query),
          VTS.createFloatVector(e.getValue()))));
    all.sort(Comparator.comparing((Pair<RID, Float> p) -> p.getSecond()).reversed());
    final List<RID> rids = new ArrayList<>(k);
    for (int i = 0; i < Math.min(k, all.size()); i++)
      rids.add(all.get(i).getFirst());
    return rids;
  }

  private LSMVectorIndex createIndex(final String similarity) {
    return createIndex(similarity, "");
  }

  private LSMVectorIndex createIndex(final String similarity, final String extra) {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create()
          .createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"" + similarity + "\", \"maxConnections\": 16, \"beamWidth\": 100" + extra + "}");
    });
    return index();
  }

  /** Writes BASE vectors and builds the main graph over them. */
  private void buildMainGraph(final LSMVectorIndex index) {
    insert(BASE);
    index.buildVectorGraphNow();
    assertThat(index.getStats().get("graphNodeCount")).as("main graph").isEqualTo((long) BASE);
    assertThat(index.getDeltaSizeForTest()).isZero();
  }

  private void awaitCutsSettled(final LSMVectorIndex index, final int segmentSize) {
    try {
      Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
          .until(() -> !index.isSegmentCutInFlightForTest() && index.getDeltaSizeForTest() < segmentSize);
    } catch (final ConditionTimeoutException e) {
      throw new AssertionError("cuts did not settle: in flight=" + index.isSegmentCutInFlightForTest() + ", buffered="
          + index.getDeltaSizeForTest() + ", stats=" + index.getStats(), e);
    }
  }

  /**
   * Joins, bounded, a writer a hook started, once the operation that held it back released its locks: a hook whose own wait timed out
   * returned with the writer still running, and the teardown must not drop the database under it. A writer still running after the
   * join is cancelled (it stops between batches) and given the cleanup limit to finish its batch; one still running after that is left
   * the database, which the teardown then does not drop.
   */
  private void joinWriter(final AtomicReference<Thread> writerRef) {
    final Thread writer = writerRef.get();
    if (writer == null)
      return;
    boolean interrupted = false;
    try {
      writer.join(TimeUnit.MINUTES.toMillis(2));
    } catch (final InterruptedException e) {
      // Recorded and restored after the cleanup wait: restored now, it would make that wait throw at once
      interrupted = true;
    }
    if (writer.isAlive()) {
      cancelWriters.set(true);
      interrupted |= awaitEnd(writer, TimeUnit.MINUTES.toNanos(1));
      if (writer.isAlive())
        strandedWriter = writer;
    }
    if (interrupted)
      Thread.currentThread().interrupt();
    assertThat(writer.isAlive()).as("the writer the hook started ended").isFalse();
    assertThat(cancelWriters.get()).as("the writer the hook started was cancelled").isFalse();
  }

  /**
   * Joins, bounded and through interrupts, a thread the test released that still owns a transaction of the database (a commit between
   * its phases, a rollback): one still running after the cleanup limit is left the database, which the teardown then does not drop. An
   * interrupt is restored only after the wait.
   */
  private void endTransactionOwner(final Thread owner) {
    final boolean interrupted = awaitEnd(owner, TimeUnit.MINUTES.toNanos(1));
    if (owner.isAlive())
      strandedWriter = owner;
    if (interrupted)
      Thread.currentThread().interrupt();
  }

  /**
   * Waits up to {@code timeoutNanos} for {@code thread} to end, through interrupts: an interrupt is recorded, not obeyed, so the cleanup
   * wait is not cut short. Returns whether one came, for the caller to restore once it is done waiting.
   */
  private static boolean awaitEnd(final Thread thread, final long timeoutNanos) {
    final long deadline = System.nanoTime() + timeoutNanos;
    boolean interrupted = false;
    for (long left = timeoutNanos; thread.isAlive() && left > 0; left = deadline - System.nanoTime()) {
      try {
        thread.join(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(left)));
      } catch (final InterruptedException e) {
        interrupted = true;
      }
    }
    return interrupted;
  }

  private static long stat(final LSMVectorIndex index, final String name) {
    return ((Number) index.getStats().get(name)).longValue();
  }

  private void insert(final int count) {
    for (int done = 0; done < count && !cancelWriters.get(); done += BATCH) {
      final int n = Math.min(BATCH, count - done);
      final float[][] batch = new float[n][];
      synchronized (this) {
        for (int i = 0; i < n; i++)
          batch[i] = vector(seed++);
      }
      final Map<RID, float[]> written = new HashMap<>();
      database.transaction(() -> {
        for (int i = 0; i < n; i++)
          written.put(database.newDocument("Doc").set("embedding", batch[i]).save().getIdentity(), batch[i]);
      });
      synchronized (this) {
        vectors.putAll(written);
      }
    }
  }

  private LSMVectorIndex index() {
    final TypeIndex typeIndex = database.getSchema().getType("Doc").getPolymorphicIndexByProperties("embedding");
    return (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
  }

  /** The segment list of the index in the database directory. */
  private LSMVectorIndexSegmentList.Content segmentList() {
    final String base = segmentListBase();
    return base == null ? null : new LSMVectorIndexSegmentList(base).read();
  }

  /** The base the segment files of the index are named from, read off its segment list file. */
  private String segmentListBase() {
    final File[] files = new File(dbPath).listFiles((dir, name) -> name.endsWith("." + LSMVectorIndexSegmentList.FILE_EXT));
    if (files == null || files.length == 0)
      return null;
    final String path = files[0].getAbsolutePath();
    return path.substring(0, path.length() - LSMVectorIndexSegmentList.FILE_EXT.length() - 1);
  }

  private List<String> segmentFiles() {
    final List<String> found = new ArrayList<>();
    final File[] files = new File(dbPath).listFiles();
    if (files != null)
      for (final File file : files) {
        final String name = file.getName();
        if (name.contains("." + LSMVectorIndexSegmentFile.GRAPH_EXT) && !name.contains("." + LSMVectorIndexSegmentList.FILE_EXT))
          found.add(name);
      }
    return found;
  }

  private static float[] vector(final long seed) {
    final Random random = new Random(seed);
    final float[] vector = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      vector[i] = (float) random.nextGaussian();
    return vector;
  }

  /** Passes everything on, and records the WARNING and SEVERE lines as "LEVEL message". */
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
      if (level.intValue() >= Level.WARNING.intValue())
        captured.add(level.getName() + " " + message);
      delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
          arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      if (level.intValue() >= Level.WARNING.intValue())
        captured.add(level.getName() + " " + message);
      delegate.log(requester, level, message, exception, context, args);
    }

    @Override
    public void flush() {
      delegate.flush();
    }
  }
}
