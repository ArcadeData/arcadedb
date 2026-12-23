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
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the order in which a graph build runs its phases, for each quantization, for a compaction and for an index emptied of
 * its vectors, and what a build leaves on the heap. Splitting the build into phase methods (#15592, step 6) must not change
 * any of it.
 */
@Tag("vector")
class VectorGraphBuildPhasesTest extends TestHelper {
  private static final int DIMENSIONS = 16;
  private static final int VECTORS    = 300;

  // The hooks of the index
  private static final String PAGES_READ    = "hook: pages read";
  private static final String LIVE_SET_READ = "hook: live set read";
  private static final String POOL_TAKEN    = "hook: build pool taken";
  private static final String DISK_SWAP     = "hook: on-disk graph swap";

  // The phases reported to the progress callback
  private static final String VALIDATING = "progress: validating";
  private static final String BUILDING   = "progress: building";
  private static final String OPTIMIZING = "progress: optimizing";
  private static final String PERSISTING = "progress: persisting";

  // What the index logs, in the words of the message
  private static final String       LOG_START     = "Building graph with";
  private static final String       LOG_JVECTOR   = "Building JVector graph index";
  private static final String       LOG_PQ        = "PQ-accelerated graph build";
  private static final String       LOG_INSERTED  = "Graph insertion completed";
  private static final String       LOG_OPTIMIZED = "Graph optimization completed";
  private static final String       LOG_BUILT     = "Built graph for index";
  private static final String       LOG_EMPTY     = "No vectors to index";
  private static final List<String> LOGGED        = List.of(LOG_START, LOG_JVECTOR, LOG_PQ, LOG_INSERTED, LOG_OPTIMIZED, LOG_BUILT,
      LOG_EMPTY);

  private final List<float[]> vectors = new ArrayList<>();
  private final List<RID>     rids    = new ArrayList<>();

  @BeforeEach
  void onlyExplicitBuilds() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
  }

  @ParameterizedTest(name = "quantization={0}")
  @ValueSource(strings = { "NONE", "INT8", "BINARY" })
  void aBuildRunsItsPhasesInOrder(final String quantization) {
    final LSMVectorIndex index = index(", \"quantization\": \"" + quantization + "\"");

    assertThat(phasesOf(index, index::buildVectorGraphNow)).containsExactly(PAGES_READ, LIVE_SET_READ, VALIDATING, LOG_START,
        LOG_JVECTOR, POOL_TAKEN, BUILDING, LOG_INSERTED, OPTIMIZING, LOG_OPTIMIZED, PERSISTING, LOG_BUILT);
    if (!"BINARY".equals(quantization)) // one bit per dimension does not tell 300 vectors apart
      assertEveryVectorFindsItsRecord(index);
  }

  @Test
  void aProductQuantizedBuildTrainsBeforeItTakesThePool() {
    final LSMVectorIndex index = index(", \"quantization\": \"PRODUCT\", \"pqClusters\": 32");

    assertThat(phasesOf(index, index::buildVectorGraphNow)).containsExactly(PAGES_READ, LIVE_SET_READ, VALIDATING, LOG_START,
        LOG_JVECTOR, LOG_PQ, POOL_TAKEN, BUILDING, LOG_INSERTED, OPTIMIZING, LOG_OPTIMIZED, PERSISTING, LOG_BUILT);
    assertThat(index.getStats().get("graphNodeCount")).isEqualTo(VECTORS);
  }

  @Test
  void aBuildThatStoresVectorsInTheGraphSwapsItInLast() {
    final LSMVectorIndex index = index(", \"storeVectorsInGraph\": true");

    assertThat(phasesOf(index, index::buildVectorGraphNow)).containsExactly(PAGES_READ, LIVE_SET_READ, VALIDATING, LOG_START,
        LOG_JVECTOR, POOL_TAKEN, BUILDING, LOG_INSERTED, OPTIMIZING, LOG_OPTIMIZED, PERSISTING, DISK_SWAP, LOG_BUILT);
    assertEveryVectorFindsItsRecord(index);
  }

  @Test
  void aCompactionRewritesTheFileBetweenThePagesAndTheLiveSet() {
    final LSMVectorIndex index = index("");
    final int fileBefore = index.getFileId();
    final List<Integer> fileAtHook = new ArrayList<>();

    final List<String> phases = phasesOf(index, callback -> index.buildGraphFromScratchWithRetry(callback, true, false, 0),
        () -> fileAtHook.add(index.getFileId()));

    assertThat(phases).containsExactly(PAGES_READ, LIVE_SET_READ, VALIDATING, LOG_START, LOG_JVECTOR, POOL_TAKEN, BUILDING,
        LOG_INSERTED, OPTIMIZING, LOG_OPTIMIZED, PERSISTING, LOG_BUILT);
    assertThat(fileAtHook.get(0)).as("the pages are read from the old file").isEqualTo(fileBefore);
    assertThat(fileAtHook.get(1)).as("the new file is in before the live set is published").isNotEqualTo(fileBefore);
    assertThat(index.getFileId()).isEqualTo(fileAtHook.get(1));
    assertEveryVectorFindsItsRecord(index);
  }

  @Test
  void anEmptiedIndexStopsAfterTheValidation() {
    final LSMVectorIndex index = index("");
    index.buildVectorGraphNow();
    database.transaction(() -> database.command("sql", "DELETE FROM V"));

    assertThat(phasesOf(index, index::buildVectorGraphNow)).containsExactly(PAGES_READ, LIVE_SET_READ, LOG_EMPTY);
    assertThat(index.getGraphIndex()).isNull();
    assertThat(index.findNeighborsFromVector(vectors.getFirst(), 5)).isEmpty();
  }

  @Test
  void aReleasingBuildDropsTheResidentGraphBeforeItReadsThePages() {
    final LSMVectorIndex index = index("");
    index.buildVectorGraphNow();

    final List<Boolean> resident = new ArrayList<>();
    phasesOf(index, index::buildVectorGraphNow, () -> resident.add(index.getGraphIndex() != null));
    assertThat(resident).as("an ordinary build keeps the graph for the searches that run beside it").containsOnly(true);

    resident.clear();
    phasesOf(index, index::buildGraphFromScratchReleasingResidentGraph, () -> resident.add(index.getGraphIndex() != null));
    assertThat(resident.getFirst()).as("released before the pages are read").isFalse();
    assertEveryVectorFindsItsRecord(index);
  }

  @Test
  void aSmallBuildCacheKeepsTheRowsOfAnInt8Corpus() {
    final LSMVectorIndex index = index(", \"quantization\": \"INT8\"");
    index.buildVectorGraphNow();
    assertThat(index.getStats().get("graphBuildQuantizedResident")).as("control: the float cache holds this corpus").isZero();

    index.buildGraphFromScratchWithRetry(null, false, false, 50);

    assertThat(index.getStats().get("graphBuildQuantizedResident")).as("the build kept quantized rows").isPositive();
    assertEveryVectorFindsItsRecord(index);
  }

  /**
   * What a build hands from one phase to the next must die with it: the published graph keeps the build's score provider, so a
   * per-build object captured there would keep everything it refers to. It names classes that exist only once the build is
   * split, so it cannot fail before that.
   */
  @ParameterizedTest(name = "quantization={0}")
  @ValueSource(strings = { "NONE", "INT8", "PRODUCT" })
  void nothingOfTheBuildStaysReachable(final String quantization) {
    final LSMVectorIndex index = index(", \"quantization\": \"" + quantization + "\", \"pqClusters\": 32");
    index.buildVectorGraphNow();

    final Set<Object> reachable = VectorHeapWalk.reachableFrom(index.getGraphIndex());
    assertThat(reachable).as("precondition: the walk enters the graph").hasSizeGreaterThan(VECTORS);
    assertThat(reachable).as("what the graph keeps of its build")
        .noneMatch(object -> object.getClass().getName().contains("GraphBuildRun")
            || object.getClass().getName().contains("BuildValidation"));
  }

  private List<String> phasesOf(final LSMVectorIndex index, final Consumer<LSMVectorIndex.GraphBuildCallback> build) {
    return phasesOf(index, build, () -> {
    });
  }

  /**
   * The phases {@code build} runs, in order: the hooks, the progress phases without their repeats, and the log lines of
   * {@link #LOGGED}. Only what the building thread does is recorded: the progress monitor samples on its own thread, at times of
   * its own.
   *
   * @param atHook run by the hooks around the live set, on the building thread
   */
  private List<String> phasesOf(final LSMVectorIndex index, final Consumer<LSMVectorIndex.GraphBuildCallback> build,
      final Runnable atHook) {
    final Thread builder = Thread.currentThread();
    final List<String> phases = new ArrayList<>();

    final Handler handler = new Handler() {
      @Override
      public void publish(final LogRecord record) {
        if (Thread.currentThread() == builder && record.getMessage() != null)
          LOGGED.stream().filter(record.getMessage()::contains).findFirst().ifPresent(phases::add);
      }

      @Override
      public void flush() {
      }

      @Override
      public void close() {
      }
    };
    final Logger logger = Logger.getLogger(LSMVectorIndex.class.getName());
    final Level previousLevel = logger.getLevel();
    handler.setLevel(Level.ALL);
    logger.setLevel(Level.ALL);
    logger.addHandler(handler);

    index.graphBuilder().setAfterPagesParsedForTest(() -> {
      phases.add(PAGES_READ);
      atHook.run();
    });
    index.graphBuilder().setAfterLiveSetReadForTest(() -> {
      phases.add(LIVE_SET_READ);
      atHook.run();
    });
    index.graphBuilder().setAfterBuildPoolTakenForTest(() -> phases.add(POOL_TAKEN));
    index.graphBuilder().setBeforeOnDiskGraphSwapForTest(() -> phases.add(DISK_SWAP));
    try {
      build.accept((phase, processedNodes, totalNodes, vectorAccesses) -> {
        final String reported = "progress: " + phase;
        if (Thread.currentThread() == builder && (phases.isEmpty() || !phases.getLast().equals(reported)))
          phases.add(reported);
      });
    } finally {
      index.graphBuilder().setAfterPagesParsedForTest(null);
      index.graphBuilder().setAfterLiveSetReadForTest(null);
      index.graphBuilder().setAfterBuildPoolTakenForTest(null);
      index.graphBuilder().setBeforeOnDiskGraphSwapForTest(null);
      logger.removeHandler(handler);
      logger.setLevel(previousLevel);
    }
    return phases;
  }

  private void assertEveryVectorFindsItsRecord(final LSMVectorIndex index) {
    int found = 0;
    for (int i = 0; i < VECTORS; i++)
      if (index.findNeighborsFromVector(vectors.get(i), 1).getFirst().getFirst().equals(rids.get(i)))
        found++;
    // Approximate: the walk may miss one, and a phase that lost or renumbered the vectors misses nearly all
    assertThat(found).as("vectors whose nearest record is their own").isGreaterThan(VECTORS * 95 / 100);
  }

  private LSMVectorIndex index(final String metadataExtra) {
    final Random random = new Random(15592);
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V BUCKETS 1");
      database.command("sql", "CREATE PROPERTY V.emb ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON V (emb) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\"" + metadataExtra + " }");
    });
    database.transaction(() -> {
      for (int i = 0; i < VECTORS; i++) {
        final float[] vector = new float[DIMENSIONS];
        for (int d = 0; d < DIMENSIONS; d++)
          vector[d] = random.nextFloat() * 2 - 1;
        vectors.add(vector);
        rids.add(database.newVertex("V").set("emb", vector).save().getIdentity());
      }
    });
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0];
  }
}
