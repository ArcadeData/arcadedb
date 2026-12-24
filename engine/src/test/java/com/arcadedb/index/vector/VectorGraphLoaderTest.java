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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the load of a persisted graph publishes and in which order (issue #15592, step 8), where no other test looked at it.
 */
class VectorGraphLoaderTest extends TestHelper {
  private static final int  DIMENSIONS = 8;
  /** Past the floor under which a graph behind the live set is rebuilt instead of reused as a prefix. */
  private static final int  COUNT      = LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE + 100;
  /** Few distinct vectors: what makes a build leave nodes unreachable. */
  private static final int  DISTINCT   = 8;
  /** The seed of a vector no record starts with. */
  private static final int  REPLACEMENT = 1_000_000;
  private static final long MUTABLE    = LSMVectorIndex.GraphState.MUTABLE.ordinal();

  /** The id of the record {@link #duringTheReadOfTheDeltaEntries} stopped at. */
  private volatile int readId;

  @Test
  void theWalkPublishesWhatTheGraphLeavesUnreachable() throws IOException {
    final long unreachable = buildAndReopen(DISTINCT);
    deleteOrdinalMap();

    search(0);

    assertThat(stat("graphLoadsFromOrdinalMap")).as("precondition: the walk decided").isZero();
    assertThat(stat("graphRebuildCount")).isZero();
    assertThat(index().graphUnreachableOrdinalsForTest()).hasSize((int) unreachable);
    assertThat(stat("deltaVectorsCount")).as("queued into the delta scan").isEqualTo(unreachable);
  }

  @Test
  void aPrefixPublishesWhatTheGraphLeavesUnreachable() {
    final long unreachable = buildAndReopen(DISTINCT);
    insert(COUNT, 1, DISTINCT);

    search(0);

    assertThat(stat("stalePrefixGraphReuses")).as("precondition").isEqualTo(1L);
    assertThat(index().graphUnreachableOrdinalsForTest()).hasSize((int) unreachable);
  }

  @Test
  void aWriteDuringTheWalkKeepsTheIndexMutable() throws Exception {
    final long unreachable = buildAndReopen(COUNT);
    deleteOrdinalMap();

    final ExecutorService writer = Executors.newSingleThreadExecutor();
    try {
      index().graphLoader().setAfterOrdinalWalkForTest(() -> {
        index().graphLoader().setAfterOrdinalWalkForTest(null);
        try {
          writer.submit(() -> insert(COUNT, 1, COUNT + 1)).get(60, TimeUnit.SECONDS);
        } catch (final Exception e) {
          throw new IllegalStateException(e);
        }
      });

      search(0);
    } finally {
      writer.shutdownNow();
    }

    assertThat(stat("graphRebuildCount")).as("precondition: the graph was loaded").isZero();
    assertThat(stat("deltaVectorsCount")).as("precondition: the write is pending").isEqualTo(unreachable + 1);
    assertThat(stat("graphState")).as("IMMUTABLE would hide the pending write from the policies").isEqualTo(MUTABLE);
  }

  @Test
  void aSessionThatWroteFirstStaysMutableWhenTheGraphCoversTheLiveSet() {
    buildAndReopen(COUNT);
    insert(COUNT, 1, COUNT + 1);
    delete(COUNT);

    search(0);

    assertThat(stat("graphRebuildCount")).as("precondition: the graph was loaded").isZero();
    assertThat(stat("stalePrefixGraphReuses")).as("precondition: and covers every live vector").isZero();
    assertThat(stat("graphState")).isEqualTo(MUTABLE);
  }

  @Test
  void aFailureAfterTheWalkRebuildsTheGraph() throws IOException {
    buildAndReopen(COUNT);
    deleteOrdinalMap();
    index().graphLoader().setAfterOrdinalWalkForTest(() -> {
      index().graphLoader().setAfterOrdinalWalkForTest(null);
      throw new IllegalStateException("on purpose");
    });

    final List<Pair<RID, Float>> found = search(7);

    assertThat(stat("graphRebuildCount")).isEqualTo(1L);
    assertThat(found.getFirst().getFirst()).isEqualTo(ridOf(7));
  }

  /**
   * The vectors a prefix does not cover are read before the graph is published. Until then the index has to say that its graph is
   * not there yet, or a second search starts a full rebuild (issue #6772), and the reads must not hold the write lock.
   */
  @Test
  void theGapOfAPrefixIsReadUnlockedAndBeforeTheGraphCountsAsLoaded() {
    final long unreachable = buildAndReopen(COUNT);
    insert(COUNT, 20, COUNT + 21);
    killAndReopen();
    // Already in the delta buffer of this session, and past LOADING: only the latch says that the graph is not there
    insert(COUNT + 20, 1, COUNT + 21);

    final AtomicBoolean walked = new AtomicBoolean();
    final Set<RID> read = new HashSet<>();
    final List<String> violations = new ArrayList<>();
    final LSMVectorIndex index = index();
    final Thread searcher = Thread.currentThread();
    final AfterRecordReadListener listener = record -> {
      if (Thread.currentThread() == searcher && walked.get() && index.getGraphIndex() == null) {
        read.add(record.getIdentity());
        if (!index.graphNotYetMaterialisedForTest())
          violations.add("the graph counts as loaded");
        if (index.isWriteLockedByCurrentThread())
          violations.add("the write lock is held");
      }
      return record;
    };
    index.graphLoader().setAfterOrdinalWalkForTest(() -> walked.set(true));
    database.getEvents().registerListener(listener);
    try {
      search(0);
    } finally {
      database.getEvents().unregisterListener(listener);
      index.graphLoader().setAfterOrdinalWalkForTest(null);
    }

    assertThat(stat("stalePrefixGraphReuses")).as("precondition").isEqualTo(1L);
    assertThat(violations).isEmpty();
    // A build may leave a node unreachable, which is read here too
    read.retainAll(ridsOf(COUNT, 21));
    assertThat(read).as("the gap, without what the session has queued itself")
        .containsExactlyInAnyOrderElementsOf(ridsOf(COUNT, 20));
    assertThat(stat("deltaVectorsCount")).isEqualTo(unreachable + 21);
  }

  /**
   * Issue #15782: the entries of the gap are read without the index lock. A re-embed that commits between the read and the publish
   * supersedes the vector id just read, and the rebuild that follows forgets the tombstone of that id when it publishes its
   * locations: an entry queued back anyway answered the record at the distance of the vector it no longer had.
   */
  @Test
  void aReembedDuringTheReadOfTheGapIsNotAnsweredWithTheReplacedVector() throws Exception {
    final long unreachable = buildAndReopen(COUNT);
    insert(COUNT, 20, COUNT + 21);
    killAndReopen();

    final RID superseded = duringTheReadOfTheDeltaEntries(true, ridsOf(COUNT, 20), rid -> reembed(rid, REPLACEMENT));

    assertThat(stat("stalePrefixGraphReuses")).as("precondition").isEqualTo(1L);
    assertThat(stat("deltaVectorsCount")).as("the superseded id is not queued next to its replacement").isEqualTo(unreachable + 20);
    assertThat(stat("mutationsSinceRebuild")).as("nor counted: 19 of the gap, and the tombstone and the vector of the re-embed")
        .isEqualTo(21L);
    assertDuringARebuild(() -> assertAnswersOnlyAtItsCurrentVector(superseded));
    assertAnswersOnlyAtItsCurrentVector(superseded);
  }

  @Test
  void aDeleteDuringTheReadOfTheGapDoesNotComeBack() throws Exception {
    buildAndReopen(COUNT);
    insert(COUNT, 20, COUNT + 21);
    killAndReopen();

    final RID deleted = duringTheReadOfTheDeltaEntries(true, ridsOf(COUNT, 20), rid -> database.transaction(() -> rid.asDocument().delete()));

    assertThat(stat("stalePrefixGraphReuses")).as("precondition").isEqualTo(1L);
    assertDuringARebuild(() -> assertThat(distancesOf(deleted, embedding(readId))).as("a deleted record answers nothing").isEmpty());
  }

  /** The same window on the vectors the build left unreachable, on each of the three publishes of a loaded graph. */
  @ParameterizedTest
  @ValueSource(strings = { "map", "walk", "prefix" })
  void aReembedDuringTheReadOfTheUnreachableVectorsIsNotAnsweredWithTheReplacedVector(final String publish) throws Exception {
    final long unreachable = buildAndReopen(DISTINCT);
    final List<RID> unreachableRids = unreachableRids();
    if (publish.equals("walk"))
      deleteOrdinalMap();
    else if (publish.equals("prefix"))
      insert(COUNT, 1, DISTINCT);

    final RID superseded = duringTheReadOfTheDeltaEntries(!publish.equals("map"), unreachableRids, rid -> reembed(rid, REPLACEMENT));

    assertThat(stat("graphRebuildCount")).as("precondition: the graph was loaded").isZero();
    assertThat(stat("stalePrefixGraphReuses")).as("precondition").isEqualTo(publish.equals("prefix") ? 1L : 0L);
    assertThat(stat("deltaVectorsCount")).as("the superseded id is not queued next to its replacement")
        .isEqualTo(unreachable + (publish.equals("prefix") ? 1 : 0));
    assertDuringARebuild(() -> assertAnswersOnlyAtItsCurrentVector(superseded));
  }

  /**
   * A commit replays before its pages are written and may still abort: the vector its replay had tombstoned at the publish is the
   * record's again, and must be found although the publish did not queue it.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aReembedThatAbortsAfterThePublishLeavesItsRecordSearchable(final boolean unreachable) throws Exception {
    buildAndReopen(unreachable ? DISTINCT : COUNT);
    final List<RID> candidates;
    if (unreachable)
      candidates = unreachableRids();
    else {
      insert(COUNT, 20, COUNT + 21);
      killAndReopen();
      candidates = ridsOf(COUNT, 20);
    }

    final CountDownLatch replayed = new CountDownLatch(1);
    final CountDownLatch published = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicReference<Thread> loser = new AtomicReference<>();
    final RID record = duringTheReadOfTheDeltaEntries(!unreachable, candidates, rid -> {
      final Thread thread = new Thread(() -> {
        try {
          database.begin();
          rid.asDocument().modify().set("vector", embedding(REPLACEMENT)).save();
          ((DatabaseInternal) database).getTransaction().commit1stPhase(true);
          replayed.countDown();
          if (!published.await(60, TimeUnit.SECONDS))
            throw new IllegalStateException("the graph was not published");
          database.rollback();
        } catch (final Throwable t) {
          failure.set(t);
          replayed.countDown();
        }
      });
      loser.set(thread);
      thread.start();
      try {
        assertThat(replayed.await(60, TimeUnit.SECONDS)).isTrue();
      } catch (final InterruptedException e) {
        throw new IllegalStateException(e);
      }
    });
    published.countDown();
    loser.get().join(60_000);
    assertThat(loser.get().isAlive()).isFalse();
    assertThat(failure.get()).isNull();

    // Asked of the buffer: a walk of the graph does not reach the record, a search for as many rows as there are would scan for it
    assertThat(index().deltaBuffer().deltaEntries()).as("only the delta scan can answer the record")
        .extracting(entry -> entry.rid).containsOnlyOnce(record);
    assertThat(distancesOf(record, embedding(readId % (unreachable ? DISTINCT : COUNT + 21)))).as("found at its own vector, once")
        .containsExactly(0f);
    assertThat(distancesOf(record, embedding(REPLACEMENT))).as("not at the vector that was never committed").doesNotContain(0f);
  }

  /** The end of a build queues what it left unreachable, read before the lock of the publish as well. */
  @Test
  void theEndOfABuildDoesNotQueueAnUnreachableVectorSupersededSinceItWasRead() {
    buildAndReopen(COUNT);
    search(0);
    final LSMVectorIndex index = index();
    final RID rid = ridOf(7);
    final int superseded = index.getVectorIndex().getVectorIdsForRid(rid)[0];
    final RID other = ridOf(8);
    final int live = index.getVectorIndex().getVectorIdsForRid(other)[0];
    final List<LSMVectorIndex.DeltaVectorEntry> read = List.of(new LSMVectorIndex.DeltaVectorEntry(superseded, rid, null),
        new LSMVectorIndex.DeltaVectorEntry(live, other, null));
    reembed(rid, REPLACEMENT);

    index.publishBuiltGraph(index.getGraphIndex(), index.getOrdinalToVectorIdForTest(), index.nextIdValue(), 0, new int[0], read);

    assertThat(index.deltaBuffer().deltaEntries()).extracting(entry -> entry.vectorId).contains(live).doesNotContain(superseded);
  }

  @Test
  void aMapNamingAnIdTheIndexNeverIssuedIsRefused() {
    buildAndReopen(COUNT);
    final LSMVectorIndexOrdinalMapFile.Content map = manifest().readOrdinalMap();
    final int[] ids = map.vectorIds().clone();
    // The highest id is deleted, so the map still covers every live vector
    delete(idOf(rid(map, ids.length - 1)));
    ids[ids.length - 1] += 1_000_000;
    writeMap(map, ids);
    killAndReopen();

    search(0);

    assertThat(stat("graphReusesWithTombstonedNodes")).isZero();
    assertThat(stat("graphRebuildCount")).isEqualTo(1L);
  }

  @Test
  void aMapMissingALiveIdBelowItsHighestIsNotAPrefix() {
    buildAndReopen(COUNT);
    final LSMVectorIndexOrdinalMapFile.Content map = manifest().readOrdinalMap();
    insert(COUNT, 1, COUNT + 1);
    delete(COUNT);
    // One live id left out, and the id just tombstoned in its place at the end: as many entries as the graph has nodes
    final int[] ids = new int[map.size()];
    System.arraycopy(map.vectorIds(), 0, ids, 0, 5);
    System.arraycopy(map.vectorIds(), 6, ids, 5, ids.length - 6);
    ids[ids.length - 1] = map.vectorIds()[ids.length - 1] + 1;
    writeMap(map, ids);
    killAndReopen();

    search(0);

    assertThat(stat("stalePrefixGraphReuses")).isZero();
    assertThat(stat("graphRebuildCount")).isEqualTo(1L);
  }

  /**
   * Loads the persisted graph with a search, and runs {@code change} on another thread once the vector of the first of
   * {@code candidates} was read (when the next one is) and before the graph is published. Returns that record.
   *
   * @param walks whether the load walks the live vectors, reading every record, before it reads those for the delta buffer
   */
  private RID duringTheReadOfTheDeltaEntries(final boolean walks, final List<RID> candidates, final Consumer<RID> change) throws Exception {
    // Asked before the load: the listener leaves the record alone, which the reader has not parsed yet
    final Map<RID, Integer> waitedFor = new HashMap<>();
    for (final RID rid : candidates)
      waitedFor.put(rid, idOf(rid));
    final LSMVectorIndex index = index();
    final Thread searcher = Thread.currentThread();
    final AtomicBoolean walked = new AtomicBoolean(!walks);
    final AtomicReference<RID> read = new AtomicReference<>();
    final AtomicBoolean changed = new AtomicBoolean();
    final ExecutorService writer = Executors.newSingleThreadExecutor();
    if (walks)
      index.graphLoader().setAfterOrdinalWalkForTest(() -> walked.set(true));
    final AfterRecordReadListener listener = record -> {
      if (Thread.currentThread() == searcher && walked.get() && index.getGraphIndex() == null && waitedFor.containsKey(record.getIdentity())) {
        if (read.compareAndSet(null, record.getIdentity()))
          readId = waitedFor.get(record.getIdentity());
        else if (!record.getIdentity().equals(read.get()) && changed.compareAndSet(false, true))
          try {
            writer.submit(() -> change.accept(read.get())).get(60, TimeUnit.SECONDS);
          } catch (final Exception e) {
            throw new IllegalStateException(e);
          }
      }
      return record;
    };
    database.getEvents().registerListener(listener);
    try {
      search(0);
    } finally {
      database.getEvents().unregisterListener(listener);
      index.graphLoader().setAfterOrdinalWalkForTest(null);
      writer.shutdownNow();
    }
    assertThat(changed).as("precondition: the vector was read and changed before the graph was published").isTrue();
    return read.get();
  }

  /** Runs {@code assertions} while a full rebuild has published its locations and not its graph yet. */
  private void assertDuringARebuild(final Runnable assertions) {
    final AtomicBoolean ran = new AtomicBoolean();
    index().graphBuilder().setAfterBuildPoolTakenForTest(() -> {
      if (ran.compareAndSet(false, true))
        assertions.run();
    });
    try {
      index().buildVectorGraphNow();
    } finally {
      index().graphBuilder().setAfterBuildPoolTakenForTest(null);
    }
    assertThat(ran).as("precondition: the rebuild was held").isTrue();
  }

  private void assertAnswersOnlyAtItsCurrentVector(final RID rid) {
    assertThat(distancesOf(rid, embedding(REPLACEMENT))).as("found at its current vector, once").containsExactly(0f);
    // Every other distance the record can have is the one between its two vectors
    assertThat(distancesOf(rid, embedding(readId))).as("not at the vector it no longer has").doesNotContain(0f);
    assertThat(distancesOf(rid, embedding(readId % DISTINCT))).as("not at the vector it no longer has").doesNotContain(0f);
  }

  private List<Float> distancesOf(final RID rid, final float[] query) {
    return index().findNeighborsFromVector(query, 2 * COUNT, 2 * COUNT).stream().filter(hit -> hit.getFirst().equals(rid))
        .map(Pair::getSecond).toList();
  }

  private void reembed(final RID rid, final int seed) {
    database.transaction(() -> rid.asDocument().modify().set("vector", embedding(seed)).save());
  }

  /** The records of the ordinals the manifest names as unreachable. */
  private List<RID> unreachableRids() {
    final LSMVectorIndexOrdinalMapFile.Content map = manifest().readOrdinalMap();
    return Arrays.stream(manifest().read().unreachableOrdinals()).mapToObj(ordinal -> rid(map, ordinal)).toList();
  }

  /** Builds and persists the graph, then reopens the database without loading it. Returns how many nodes the build left unreachable. */
  private long buildAndReopen(final int distinct) {
    database.transaction(() -> {
      final var type = database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create();
      type.createProperty("id", Type.INTEGER);
      type.createProperty("vector", Type.ARRAY_OF_FLOATS);
      database.command("sql",
          "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS + ", \"similarity\": \"EUCLIDEAN\" }");
    });
    configure();
    insert(0, COUNT, distinct);
    index().buildVectorGraphNow();
    final long unreachable = stat("unreachableGraphNodes");
    if (distinct < COUNT)
      assertThat(unreachable).as("precondition: the build leaves nodes unreachable").isPositive();

    reopenDatabase();
    configure();
    assertThat(index().getGraphIndex()).as("precondition: nothing loaded the graph").isNull();
    return unreachable;
  }

  private void killAndReopen() {
    ((DatabaseInternal) database).kill();
    database.close();
    database = factory.open();
    configure();
  }

  /** Nothing drains the delta buffer or rebuilds the graph behind the assertions. */
  private void configure() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 600_000);
  }

  private void insert(final int from, final int count, final int distinct) {
    database.transaction(() -> {
      for (int id = from; id < from + count; id++)
        database.newDocument("Doc").set("id", id).set("vector", embedding(id % distinct)).save();
    });
  }

  private void delete(final int id) {
    database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE id = ?", id).close());
  }

  private List<Pair<RID, Float>> search(final int id) {
    return index().findNeighborsFromVector(embedding(id), 5, 64);
  }

  private static float[] embedding(final int seed) {
    final Random random = new Random(15592L * 31 + seed);
    final float[] vector = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      vector[d] = random.nextFloat();
    return vector;
  }

  private LSMVectorIndexGraphManifest manifest() {
    return new LSMVectorIndexGraphManifest(index().getGraphFilePathForTest().toString());
  }

  private void deleteOrdinalMap() throws IOException {
    Files.delete(manifest().getOrdinalMapFilePath());
  }

  private void writeMap(final LSMVectorIndexOrdinalMapFile.Content original, final int[] ids) {
    new LSMVectorIndexOrdinalMapFile(index().getGraphFilePathForTest().toString()).write(ids, id -> {
      final int ordinal = Arrays.binarySearch(original.vectorIds(), id);
      return ordinal >= 0 ? rid(original, ordinal) : new RID(original.bucketIds()[0], 1_000_000);
    });
  }

  private static RID rid(final LSMVectorIndexOrdinalMapFile.Content map, final int ordinal) {
    return new RID(map.bucketIds()[ordinal], map.positions()[ordinal]);
  }

  private int idOf(final RID rid) {
    return database.lookupByRID(rid, true).asDocument().getInteger("id");
  }

  private RID ridOf(final int id) {
    try (final ResultSet rs = database.query("sql", "SELECT @rid FROM Doc WHERE id = ?", id)) {
      return rs.next().getProperty("@rid");
    }
  }

  private List<RID> ridsOf(final int from, final int count) {
    return IntStream.range(from, from + count).mapToObj(this::ridOf).toList();
  }

  private long stat(final String name) {
    return index().getStats().get(name);
  }

  private LSMVectorIndex index() {
    return (LSMVectorIndex) database.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector").getIndexesOnBuckets()[0];
  }
}
