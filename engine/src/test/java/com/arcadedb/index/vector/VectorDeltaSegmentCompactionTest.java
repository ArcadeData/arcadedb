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
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.io.File;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A compaction renumbers every live vector id, and the delta segments are remapped with it (issue #13954): each segment's ids are
 * translated in the same write-locked step as the main graph's ordinal map, an id no longer live becoming a tombstone, the ids files
 * and the segment list rewritten, and the segment files follow the index to the base of the graph file it persists under its new name.
 */
@Tag("vector")
class VectorDeltaSegmentCompactionTest {
  // Each test invocation gets a directory of its own under it, so a writer a test leaves running keeps its fixture: no later setUp()
  // deletes it
  private static final String            DB_BASE_PATH = "target/test-databases/VectorDeltaSegmentCompactionTest";
  private static final AtomicInteger     INVOCATIONS  = new AtomicInteger();
  private static final int               DIMENSIONS   = 16;
  private static final int               BASE         = 200;
  private static final int               SEGMENT_SIZE = 200;
  private static final int               BATCH        = 50;
  private static final int               EF_SEARCH    = 400;
  private static final int               K            = 10;
  private static final Duration          SETTLE       = Duration.ofMinutes(3);
  private static final VectorTypeSupport VTS          = VectorizationProvider.getInstance().getVectorTypeSupport();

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
    configure(database);
  }

  @AfterEach
  void tearDown() {
    final Thread stranded = strandedWriter;
    if (stranded != null && stranded.isAlive()) {
      // Not dropped under a live transaction. Failed loudly, with where the writer is stuck, rather than skipped: the next test of the
      // class would start on the same path next to it, and a quiet skip turns one red test into several confusing ones
      final AssertionError error = new AssertionError("writer " + stranded.getName()
          + " still running after its cancellation: database left in place at " + dbPath);
      error.setStackTrace(stranded.getStackTrace());
      throw error;
    }
    if (database != null && database.isOpen())
      database.drop();
    FileUtils.deleteRecursively(new File(dbPath));
  }

  private static void configure(final Database db) {
    // No full rebuild may run behind the test's back: each one is started by the test
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 0);
    db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 1_000);
  }

  /**
   * Between the renumbering and the publish of the graph the compaction builds, the segments serve the renumbered ids: the same
   * top-k as before the compaction, by the plain walk and by the pre-filter plan that reads allow-list members from the segments by
   * id (through the segment's lookup, its id array holding tombstones now). And the same after the compaction.
   */
  @Test
  void compactionKeepsTopKUnchanged() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 1.0f);
    final LSMVectorIndex index = loadIntoSegments(800);
    assertThat(index.getSegmentCountForTest()).as("segments before the compaction").isEqualTo(4);
    deleteEvery(2, 5);
    final int[] idsBefore = index.segmentVectorIdsForTest();
    assertThat(idsBefore).as("segment ids before the compaction").doesNotContain(-1);
    int liveBefore = 0;
    for (final int id : idsBefore)
      if (index.residentLocationsForTest().isLive(id))
        liveBefore++;
    assertThat(liveBefore).as("live segment ids before the compaction").isLessThan(idsBefore.length);

    final Set<RID> allowed = allowList();
    final List<List<RID>> before = topK(index, null);
    final List<List<RID>> filteredBefore = topK(index, allowed);
    for (int q = 0; q < before.size(); q++) {
      assertThat(before.get(q)).as("query %d before the compaction", q).containsExactlyElementsOf(bruteForce(query(q), null));
      assertThat(filteredBefore.get(q)).as("filtered query %d before the compaction", q)
          .containsExactlyElementsOf(bruteForce(query(q), allowed));
    }

    final AtomicReference<List<List<RID>>> inWindow = new AtomicReference<>();
    final AtomicReference<List<List<RID>>> filteredInWindow = new AtomicReference<>();
    final AtomicReference<int[]> idsInWindow = new AtomicReference<>();
    index.setBeforeGraphPublishForTest(() -> {
      idsInWindow.set(index.segmentVectorIdsForTest());
      inWindow.set(topK(index, null));
      filteredInWindow.set(topK(index, allowed));
    });
    try {
      compact();
    } finally {
      index.setBeforeGraphPublishForTest(null);
    }

    assertThat(idsInWindow.get()).as("the compaction ran its renumbering in the window").isNotNull();
    assertThat(idsInWindow.get()).as("segment ids in the window: the deleted ones are tombstones").contains(-1)
        .hasSameSizeAs(idsBefore);
    int live = 0;
    for (final int id : idsInWindow.get())
      if (id >= 0)
        live++;
    assertThat(live).as("live segment ids in the window").isEqualTo(liveBefore);
    for (int q = 0; q < before.size(); q++) {
      assertThat(inWindow.get().get(q)).as("query %d between the renumbering and the new graph", q)
          .containsExactlyElementsOf(before.get(q));
      assertThat(filteredInWindow.get().get(q)).as("filtered query %d between the renumbering and the new graph", q)
          .containsExactlyElementsOf(filteredBefore.get(q));
    }

    final List<List<RID>> after = topK(index, null);
    final List<List<RID>> filteredAfter = topK(index, allowed);
    for (int q = 0; q < before.size(); q++) {
      assertThat(after.get(q)).as("query %d after the compaction", q).containsExactlyElementsOf(before.get(q));
      assertThat(filteredAfter.get(q)).as("filtered query %d after the compaction", q).containsExactlyElementsOf(filteredBefore.get(q));
    }
    assertEveryRecordFoundOnce(index);
  }

  /**
   * A crash after the first segment's ids file was rewritten, before the others and the list. The rewrites run once the compaction
   * saved the configuration naming its new data file, so the index reopens on that file, under the name the compaction gave it.
   * No segment serves an id the reopened data file gives another record, and every live record is still returned by the query of its
   * own vector, exactly once.
   */
  @Test
  void crashBetweenIdRewritesLosesNothing() {
    crashDuringCompaction((index, crash) -> index.setBetweenSegmentIdRewritesForTest(crash), null);
  }

  /**
   * A segment list written for another data file than the one the index opens on (a crash during a compaction left one generation's
   * list next to the other generation's data file) names vector ids that file gives other records: it is discarded whole, every
   * segment dropped and its files swept, and the vectors come back through the gap.
   */
  @Test
  void aListStampedForAnotherDataFileIsDiscardedWhole() {
    final LSMVectorIndex index = loadIntoSegments(1_600);
    assertThat(index.getSegmentCountForTest()).isEqualTo(8);
    final String base = index.segmentBasePathForTest();
    final int dataFile = index.getFileId();
    database.close();

    final LSMVectorIndexSegmentList list = new LSMVectorIndexSegmentList(base);
    final LSMVectorIndexSegmentList.Content content = list.read();
    assertThat(content.dataFileId()).as("the list is stamped with the data file its ids belong to").isEqualTo(dataFile);
    list.write(new LSMVectorIndexSegmentList.Content(content.nextNumber(), content.entries(), dataFile + 1));
    assertThat(segmentFiles()).as("segment files before the reopen").hasSize(16);

    database = factory.open();
    configure(database);
    final LSMVectorIndex reopened = index();
    assertThat(reopened.getSegmentCountForTest()).as("segments served from a list of another data file").isZero();
    assertThat(stat(reopened, "segmentsDroppedAtOpen")).as("segments dropped at the reopen").isEqualTo(8L);
    assertThat(segmentFiles()).as("segment files left").isEmpty();
    assertThat(new LSMVectorIndexSegmentList(base).read().dataFileId()).as("the rewritten list's stamp").isEqualTo(dataFile);
    assertEveryRecordIsItsOwnNearest(reopened);
    assertEveryRecordFoundOnce(reopened);
  }

  /**
   * A crash right after the segment list was rewritten with the renumbered ids. Whichever data file the index reopens on, no segment
   * may serve renumbered ids against a data file that names the old ones: every live record is still its own nearest neighbour, found
   * exactly once.
   */
  @Test
  void crashAfterTheSegmentListRewriteServesNoRenumberedIdAgainstTheOldDataFile() {
    crashDuringCompaction((index, crash) -> index.setAfterSegmentListRewriteForTest(crash), null);
  }

  /**
   * A crash right before the compaction saves the configuration that names its new data file: the index reopens on the old data file,
   * and its segments must still hold the ids that file names.
   */
  @Test
  void crashBeforeTheConfigurationSaveKeepsTheOldIds() {
    crashDuringCompaction((index, crash) -> index.setBeforeCompactionConfigSaveForTest(crash), (reopened, idsBefore) -> {
      // The crash came before the configuration named the new data file: the index reopens on the old one, with its segments
      assertThat(reopened.getSegmentCountForTest()).as("segments served at the reopen").isEqualTo(8);
      assertThat(stat(reopened, "segmentsDroppedAtOpen")).as("segments dropped at the reopen").isZero();
      // ...holding exactly the ids they held before the compaction, which that data file still names
      assertThat(reopened.segmentVectorIdsForTest()).as("ids of the reopened segments").containsExactly(idsBefore);
    });
  }

  /**
   * Loads 8 segments, deletes 40% of the records, and compacts with {@code arm} installing a hook that kills the database and throws;
   * then reopens, runs {@code atReopen} (if any) with the segment ids before the compaction, and checks every live record against the
   * query of its own vector.
   */
  private void crashDuringCompaction(final BiConsumer<LSMVectorIndex, Runnable> arm, final BiConsumer<LSMVectorIndex, int[]> atReopen) {
    // Past the size below which a reopened index rebuilds a graph that misses vectors instead of reusing it, which would absorb the
    // segments before they could serve a query
    final LSMVectorIndex index = loadIntoSegments(1_600);
    assertThat(index.getSegmentCountForTest()).as("segments before the compaction").isEqualTo(8);
    deleteEvery(2, 5);
    final int[] idsBefore = index.segmentVectorIdsForTest();

    final CountDownLatch crashed = new CountDownLatch(1);
    final AtomicBoolean armed = new AtomicBoolean(true);
    arm.accept(index, () -> {
      if (!armed.getAndSet(false))
        return;
      ((DatabaseInternal) database).kill();
      // Only once the kill returned: the reopen below relies on a crash, not merely on the hook having been reached
      crashed.countDown();
      throw new IllegalStateException("simulated crash during the compaction");
    });
    final Throwable thrown = catchThrowable(this::compact);
    assertThat(crashed.getCount()).as("the compaction reached the crash point").isZero();
    assertThat(thrown).as("the compaction's failure").isNotNull();
    Throwable cause = thrown;
    while (cause.getCause() != null && !"simulated crash during the compaction".equals(cause.getMessage()))
      cause = cause.getCause();
    assertThat(cause).as("the root of " + thrown).hasMessage("simulated crash during the compaction");
    // kill() left the files as a crash leaves them; close() only unregisters the instance
    database.close();

    database = factory.open();
    configure(database);
    final LSMVectorIndex reopened = index();
    // Before any search: a first search may rebuild the graph and absorb the segments
    if (atReopen != null)
      atReopen.accept(reopened, idsBefore);
    assertEveryRecordIsItsOwnNearest(reopened);
    assertEveryRecordFoundOnce(reopened);
  }

  /** A merge in flight across a compaction read its victims by the old ids: it is abandoned, nothing of it published or left. */
  @Test
  void compactionAbandonsAMergeInFlight() throws Exception {
    final LSMVectorIndex index = loadIntoSegments(800);
    assertThat(index.getSegmentCountForTest()).isEqualTo(4);
    final long mergesBefore = stat(index, "segmentMerges");

    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean releaseTimedOut = new AtomicBoolean();
    index.setBeforeSegmentMergePublishForTest(() -> {
      entered.countDown();
      try {
        // A merge resumed by the timeout rather than by the compaction would publish on its own schedule: reported, not hidden
        if (!release.await(2, TimeUnit.MINUTES))
          releaseTimedOut.set(true);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    try {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 2);
      insert(SEGMENT_SIZE);
      assertThat(entered.await(2, TimeUnit.MINUTES)).as("a merge reached its publish").isTrue();
      deleteEvery(2, 5);
      compact();
    } finally {
      release.countDown();
      index.setBeforeSegmentMergePublishForTest(null);
    }
    awaitCutsSettled(index);
    assertThat(releaseTimedOut.get()).as("the parked merge was resumed by the test, not by its timeout").isFalse();

    assertThat(stat(index, "segmentMerges")).as("merges published").isEqualTo(mergesBefore);
    assertThat(segmentFiles()).as("segment files left").hasSize(2 * index.getSegmentCountForTest());
    assertEveryRecordFoundOnce(index);
  }

  /**
   * The bodies the open after a crash verified are remembered per segment base, so a schema-reload successor does not read them again.
   * A drop of the index forgets them, so the JVM-wide map holds no base whose segments are gone.
   */
  @Test
  void aDropForgetsTheVerifiedBodiesOfItsSegments() {
    final String base = verifiedAfterACrash();
    database.command("sql", "DROP INDEX `Doc[embedding]`");
    assertThat(LSMVectorIndexSegments.verifiedBodiesForTest(base)).as("verified bodies after the drop").isZero();
  }

  /**
   * A compaction whose rebuild covers the segments deletes them, and forgets their verified bodies with them; any segment it keeps
   * moves to the new base with its verified body (the move itself is pinned by LSMVectorIndexSegmentsTest).
   */
  @Test
  void aCompactionLeavesNoVerifiedBodyAtTheOldBase() {
    final String baseBefore = verifiedAfterACrash();
    compact();
    final LSMVectorIndex compacted = index();
    final String baseAfter = compacted.segmentBasePathForTest();
    assertThat(baseAfter).as("segment base after the compaction").isNotEqualTo(baseBefore);
    assertThat(LSMVectorIndexSegments.verifiedBodiesForTest(baseBefore)).as("verified bodies left at the old base").isZero();
    assertThat(LSMVectorIndexSegments.verifiedBodiesForTest(baseAfter)).as("verified bodies at the new base: one per segment kept")
        .isEqualTo(compacted.getSegmentCountForTest());
  }

  /** Two segments, a crash, and the open after it, which verifies both bodies: returns their base. */
  private String verifiedAfterACrash() {
    final LSMVectorIndex before = loadIntoSegments(400);
    assertThat(before.getSegmentCountForTest()).isEqualTo(2);
    final String base = before.segmentBasePathForTest();
    ((DatabaseInternal) database).kill();
    // kill() left the files as a crash leaves them; close() only unregisters the instance
    database.close();

    database = factory.open();
    configure(database);
    assertThat(index().getSegmentCountForTest()).as("segments loaded after the crash").isEqualTo(2);
    assertThat(LSMVectorIndexSegments.verifiedBodiesForTest(base)).as("bodies verified by the open after the crash").isEqualTo(2);
    return base;
  }

  /**
   * Segments cut while the compaction builds its graph hold ids it does not cover, so they outlive it. The compaction renamed the index
   * and its graph is persisted under the new name: the segment files and their list move to that graph file's base, and the reopened
   * index finds them there.
   */
  @Test
  void segmentsSurviveCompactionAndReopenUnderTheNewName() {
    final LSMVectorIndex index = loadIntoSegments(400);
    assertThat(index.getSegmentCountForTest()).isEqualTo(2);
    deleteEvery(2, 5);
    final String baseBefore = index.segmentBasePathForTest();

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicReference<Thread> writerRef = new AtomicReference<>();
    index.setAfterLiveSetReadForTest(() -> {
      final Thread writer = new Thread(() -> {
        try {
          insert(4 * SEGMENT_SIZE);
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
        awaitCutsSettled(index);
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    try {
      compact();
    } finally {
      index.setAfterLiveSetReadForTest(null);
      joinWriter(writerRef);
    }
    assertThat(failure.get()).as("the writes made during the compaction").isNull();

    final int kept = index.getSegmentCountForTest();
    // 360 vectors in the compaction's graph and 800 cut while it built: past the size below which a reopened index rebuilds a graph
    // that misses vectors instead of reusing it, which would absorb the segments
    assertThat(kept).as("segments cut during the compaction's build").isEqualTo(4);
    final String baseAfter = index.segmentBasePathForTest();
    assertThat(baseAfter).as("the base of the segment files after the compaction").isNotEqualTo(baseBefore);
    assertThat(new File(baseBefore + "." + LSMVectorIndexSegmentList.FILE_EXT)).as("the list at the old base").doesNotExist();
    assertThat(new LSMVectorIndexSegmentList(baseAfter).read().entries()).as("the list at the new base").hasSize(kept);
    final List<String> files = segmentFiles();
    assertThat(files).as("segment files").hasSize(2 * kept);
    final String newPrefix = new File(baseAfter).getName() + ".";
    for (final String file : files)
      assertThat(file).as("segment file name").startsWith(newPrefix);

    assertEveryRecordFoundOnce(index);
    final List<List<RID>> before = topK(index, null);

    database.close();
    database = factory.open();
    configure(database);
    final LSMVectorIndex reopened = index();
    assertThat(reopened.getSegmentCountForTest()).as("segments loaded at the reopen").isEqualTo(kept);
    assertThat(stat(reopened, "segmentsDroppedAtOpen")).as("segments dropped at the reopen").isZero();
    final List<List<RID>> after = topK(reopened, null);
    assertThat(reopened.getSegmentCountForTest()).as("segments serving the searches after the reopen").isEqualTo(kept);
    assertThat(stat(reopened, "segmentSearches")).as("searches that read the segments after the reopen").isGreaterThan(0L);
    for (int q = 0; q < before.size(); q++)
      assertThat(after.get(q)).as("query %d after the reopen", q).containsExactlyElementsOf(before.get(q));
    assertEveryRecordFoundOnce(reopened);
  }

  // ---------------------------------------------------------------------------------------------------------------------------

  /** Builds the main graph over BASE vectors, then cuts {@code segmentVectors} more into segments. */
  private LSMVectorIndex loadIntoSegments(final int segmentVectors) {
    final LSMVectorIndex index = createIndex();
    insert(BASE);
    index.buildVectorGraphNow();
    assertThat(index.getStats().get("graphNodeCount")).as("main graph").isEqualTo((long) BASE);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, SEGMENT_SIZE);
    insert(segmentVectors);
    awaitCutsSettled(index);
    assertThat(index.getDeltaSizeForTest()).as("buffered").isZero();
    return index;
  }

  /** Deletes {@code perFive} of every five records written, spread over the main graph and the segments. */
  private void deleteEvery(final int perFive, final int of) {
    final List<RID> doomed = new ArrayList<>();
    int i = 0;
    for (final RID rid : vectors.keySet())
      if (i++ % of < perFive)
        doomed.add(rid);
    database.transaction(() -> {
      for (final RID rid : doomed)
        rid.asDocument().delete();
    });
    for (final RID rid : doomed)
      vectors.remove(rid);
  }

  private void compact() {
    database.command("sql", "COMPACT INDEX `Doc[embedding]`");
  }

  private List<List<RID>> topK(final LSMVectorIndex index, final Set<RID> allowed) {
    final List<List<RID>> lists = new ArrayList<>();
    for (int q = 0; q < 20; q++) {
      final List<Pair<RID, Float>> found = allowed == null ?
          index.findNeighborsFromVector(query(q), K, EF_SEARCH) :
          index.findNeighborsFromVector(query(q), K, EF_SEARCH, allowed);
      final List<RID> rids = new ArrayList<>(found.size());
      for (final Pair<RID, Float> row : found)
        rids.add(row.getFirst());
      lists.add(rids);
    }
    return lists;
  }

  /** One record in three, so the members the pre-filter plan reads include segment rows. */
  private Set<RID> allowList() {
    final Set<RID> allowed = new HashSet<>();
    int i = 0;
    for (final RID rid : vectors.keySet())
      if (i++ % 3 == 0)
        allowed.add(rid);
    return allowed;
  }

  private static float[] query(final int q) {
    return vector(1_000_000 + q);
  }

  /** Every live record is returned by the query of its own vector, exactly once. */
  private void assertEveryRecordFoundOnce(final LSMVectorIndex index) {
    for (final Map.Entry<RID, float[]> e : vectors.entrySet()) {
      int seen = 0;
      for (final Pair<RID, Float> row : index.findNeighborsFromVector(e.getValue(), 5, EF_SEARCH))
        if (row.getFirst().equals(e.getKey()))
          seen++;
      assertThat(seen).as("times %s is returned by the query of its own vector", e.getKey()).isEqualTo(1);
    }
  }

  /**
   * Every live record is the top hit of the query of its own vector: a segment serving an id against a data file that gives it to
   * another record would put that record first, at the same score.
   */
  private void assertEveryRecordIsItsOwnNearest(final LSMVectorIndex index) {
    for (final Map.Entry<RID, float[]> e : vectors.entrySet()) {
      final List<Pair<RID, Float>> found = index.findNeighborsFromVector(e.getValue(), 1, EF_SEARCH);
      assertThat(found).as("nearest of %s", e.getKey()).isNotEmpty();
      assertThat(found.get(0).getFirst()).as("nearest of the vector of %s", e.getKey()).isEqualTo(e.getKey());
    }
  }

  private List<RID> bruteForce(final float[] query, final Set<RID> allowed) {
    final List<Pair<RID, Float>> all = new ArrayList<>();
    for (final Map.Entry<RID, float[]> e : vectors.entrySet())
      if (allowed == null || allowed.contains(e.getKey()))
        all.add(new Pair<>(e.getKey(), VectorSimilarityFunction.COSINE.compare(VTS.createFloatVector(query),
            VTS.createFloatVector(e.getValue()))));
    all.sort(Comparator.comparing((Pair<RID, Float> p) -> p.getSecond()).reversed());
    final List<RID> rids = new ArrayList<>(K);
    for (int i = 0; i < Math.min(K, all.size()); i++)
      rids.add(all.get(i).getFirst());
    return rids;
  }

  private LSMVectorIndex createIndex() {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create()
          .createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"maxConnections\": 16, \"beamWidth\": 100}");
    });
    return index();
  }

  private void awaitCutsSettled(final LSMVectorIndex index) {
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
        .until(() -> !index.isSegmentCutInFlightForTest() && index.getDeltaSizeForTest() < SEGMENT_SIZE);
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

  /** The segment graph and id files in the database directory, staged ones included; the segment list is not one. */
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
}
