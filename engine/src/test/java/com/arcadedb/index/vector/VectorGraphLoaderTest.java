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

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
  private static final long MUTABLE    = LSMVectorIndex.GraphState.MUTABLE.ordinal();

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
