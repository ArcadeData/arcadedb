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
import com.arcadedb.exception.VectorGraphBuildRefusedException;
import com.arcadedb.index.TypeIndex;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins the decisions of when and whether the graph of a vector index is rebuilt: where the mutation threshold comes from, when
 * a search rebuilds a small resident graph, how the delta-scan budget is derived and when its amortization window starts
 * again, and that the deferral and refusal warnings are logged once per streak under the index's own logger. Moving these
 * decisions out of {@link LSMVectorIndex} (#15592, step 4) must not change any of it.
 */
class VectorRebuildPolicyTest extends TestHelper {
  private static final int DIMENSIONS = 16;

  private final Random random = new Random(15592);

  @BeforeEach
  void noBackgroundOrScanTriggeredBuild() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1000);
  }

  @Test
  void thresholdsComeFromTheIndexThenTheDatabaseAndScaleWithTheGraph() {
    final LSMVectorIndex index = index(", \"mutationsBeforeRebuild\": 37", 300);
    assertThat(stat(index, "effectiveMutationsThreshold")).as("the index's own setting wins over the database's 1000").isEqualTo(37L);
    final int graphSize = index.getGraphIndex().size();
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0.5f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_PENDING_MUTATIONS, 0);
    assertThat(stat(index, "effectiveMutationsThreshold")).isEqualTo(Math.max(37L, graphSize / 2));
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_PENDING_MUTATIONS, 100);
    assertThat(stat(index, "effectiveMutationsThreshold")).as("the ceiling caps the ratio term").isEqualTo(100L);
  }

  @Test
  void aResidentSmallGraphIsRebuiltBySearchOnlyOnceTheThresholdIsReached() {
    // #12342: a resident graph under ASYNC_REBUILD_MIN_GRAPH_SIZE is rebuilt on the search thread only at the threshold
    final LSMVectorIndex index = index(", \"mutationsBeforeRebuild\": 50", 300);
    final long builds = stat(index, "graphRebuildCount");
    insert(10);
    index.findNeighborsFromVector(query(), 5);
    assertThat(stat(index, "graphRebuildCount")).as("10 writes are searched through the delta buffer").isEqualTo(builds);
    // Less the nodes a build left unreachable and re-queued on purpose (issue #7190): not writes waiting for a rebuild
    assertThat(PendingDeltaVectors.of(index)).isEqualTo(10L);
    insert(40);
    index.findNeighborsFromVector(query(), 5);
    assertThat(stat(index, "graphRebuildCount")).as("the 50th write makes the next search rebuild").isEqualTo(builds + 1);
    assertThat(PendingDeltaVectors.of(index)).isZero();
  }

  @Test
  void aBuildStartsTheScanAmortizationWindowAgain() {
    final LSMVectorIndex index = index("", 300);
    insert(20);
    index.findNeighborsFromVector(query(), 5);
    assertThat(stat(index, "deltaScanWorkSinceRebuild")).as("precondition: the search scanned the buffer").isPositive();
    index.buildVectorGraphNow();
    assertThat(stat(index, "deltaScanWorkSinceRebuild")).isZero();
  }

  @Test
  void theScanBudgetStatsAreDerivedFromTheirInputs() {
    final LSMVectorIndex index = index(", \"mutationsBeforeRebuild\": 10", 300);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0.5f);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0.05f);
    for (int i = 0; i < 5; i++)
      index.findNeighborsFromVector(query(), 5);
    final Map<String, Long> stats = index.getStats(); // one snapshot, no search in between
    final long walk = stats.get("graphWalkVisitedAvg");
    assertThat(walk).as("precondition: the searches walked the graph").isPositive();
    assertThat(stats.get("deltaScanBudget")).isEqualTo(Math.max(10L, (long) Math.max(1.0d, walk * (double) 0.05f)));
    final long work = (long) index.getGraphIndex().size() * 40; // beamWidth, not maxConnections
    assertThat(stats.get("estimatedRebuildWork")).isEqualTo(work);
    assertThat(stats.get("deltaScanWorkTarget")).isEqualTo((long) ((double) work * 0.05f));
  }

  @Test
  void anOnlineRebuildDeferralWarnsOncePerStreakUnderTheIndexLogger() {
    final LSMVectorIndex index = index("", 300);
    try (final IndexLogCapture log = new IndexLogCapture()) {
      assertThat(index.rebuildPolicy().admitOnlineRebuild(0L, 0L, true)).isFalse();
      assertThat(index.rebuildPolicy().admitOnlineRebuild(0L, 0L, true)).isFalse();
      index.buildVectorGraphNow(); // a build that got through ends the streak
      assertThat(index.rebuildPolicy().admitOnlineRebuild(0L, 0L, true)).isFalse();
      assertThat(log.levelsOf("Deferring the graph rebuild")).containsExactly(Level.WARNING, Level.FINE, Level.WARNING);
    }
  }

  @Test
  void aSearchBuildRefusalWarnsOncePerStreakUnderTheIndexLogger() {
    final LSMVectorIndex index = index("", 300);
    try (final IndexLogCapture log = new IndexLogCapture()) {
      assertThatThrownBy(() -> index.rebuildPolicy().fitSearchBuildToHeap(154_528, 1L << 20, 0L)).isInstanceOf(VectorGraphBuildRefusedException.class);
      assertThatThrownBy(() -> index.rebuildPolicy().fitSearchBuildToHeap(154_528, 1L << 20, 0L)).isInstanceOf(VectorGraphBuildRefusedException.class);
      assertThat(index.rebuildPolicy().fitSearchBuildToHeap(1_000, 1L << 40, 0L)).as("a build that fits ends the streak").isZero();
      assertThatThrownBy(() -> index.rebuildPolicy().fitSearchBuildToHeap(154_528, 1L << 20, 0L)).isInstanceOf(VectorGraphBuildRefusedException.class);
      assertThat(log.levelsOf("searchRebuildsRefusedForMemory")).containsExactly(Level.WARNING, Level.FINE, Level.WARNING);
      assertThat(stat(index, "searchRebuildsRefusedForMemory")).isEqualTo(3L);
    }
  }

  /**
   * Captures what is logged under the logger of {@link LSMVectorIndex}, FINE included, so a test can tell a warning logged
   * under the index's category from one logged under another class.
   */
  static final class IndexLogCapture extends Handler implements AutoCloseable {
    private final Logger          logger        = Logger.getLogger(LSMVectorIndex.class.getName());
    private final Level           previousLevel = logger.getLevel();
    private final List<LogRecord> records       = new ArrayList<>();

    IndexLogCapture() {
      setLevel(Level.ALL);
      logger.setLevel(Level.ALL);
      logger.addHandler(this);
    }

    /** The levels of the captured records whose message contains {@code fragment}, in the order they were logged. */
    List<Level> levelsOf(final String fragment) {
      synchronized (records) {
        return records.stream().filter(r -> r.getMessage() != null && r.getMessage().contains(fragment)).map(LogRecord::getLevel)
            .toList();
      }
    }

    @Override
    public void publish(final LogRecord record) {
      synchronized (records) {
        records.add(record);
      }
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
      logger.removeHandler(this);
      logger.setLevel(previousLevel);
    }
  }

  private LSMVectorIndex index(final String metadataExtra, final int records) {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V BUCKETS 1");
      database.command("sql", "CREATE PROPERTY V.emb ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON V (emb) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"maxConnections\": 12, \"beamWidth\": 40" + metadataExtra + " }");
    });
    database.transaction(() -> {
      for (int i = 0; i < records; i++)
        database.newVertex("V").set("emb", randomVector()).save();
    });
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();
    return index;
  }

  private void insert(final int count) {
    for (int i = 0; i < count; i++)
      database.transaction(() -> database.newVertex("V").set("emb", randomVector()).save());
  }

  private float[] randomVector() {
    final float[] v = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      v[d] = random.nextFloat() * 2 - 1;
    return v;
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
