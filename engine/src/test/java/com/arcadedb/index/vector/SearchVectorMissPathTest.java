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
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A search that scores a vector the search cache does not hold reads its quantized row from the index page. The answer must be
 * the one a resident vector gives, whichever way the cache is sized (all resident, far smaller than the index so almost every
 * candidate misses, or off), and the miss must not allocate a vector per candidate: with INT8 the row is dequantized into
 * a buffer the search reuses.
 */
class SearchVectorMissPathTest {
  private static final String DB_PATH     = "target/test-databases/SearchVectorMissPathTest";
  private static final int    DIMENSIONS  = 512;
  private static final int    NUM_VECTORS = 2_000;
  private static final int    QUERIES     = 25;
  private static final int    K           = 10;
  private static final int    EF_SEARCH   = 100;
  // Per vector read from its page. A float[512] alone is 2,064 bytes, so a vector allocated per candidate is above it in every window
  private static final long   MAX_BYTES   = 1_000;
  private static final int    MAX_WINDOWS = 40;

  @BeforeEach
  @AfterEach
  void cleanup() {
    GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_SIZE.reset();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  /**
   * What {@link #QUERIES} searches answered, how many vectors they read from their page and the bytes they allocated: -1 when
   * allocation is not measured, never a difference of two -1 samples (zero).
   */
  private record Run(List<List<Pair<RID, Float>>> answers, long fetches, long allocatedBytes) {
    long bytesPerFetch() {
      return allocatedBytes < 0 ? -1 : allocatedBytes / fetches;
    }

    @Override
    public String toString() {
      return allocatedBytes + " bytes / " + fetches + " fetches";
    }
  }

  @Test
  void theAnswerDoesNotDependOnTheSizeOfTheSearchCache() {
    final float[][] vectors = createIndex();

    final Run resident = searchWith(0, vectors);
    final Run missing = searchWith(100, vectors);
    final Run off = searchWith(-1, vectors);

    assertThat(resident.answers().getFirst()).hasSize(K);
    assertThat(missing.answers()).isEqualTo(resident.answers());
    assertThat(off.answers()).isEqualTo(resident.answers());
    assertThat(missing.fetches()).as("a cache of 100 vectors misses on most candidates").isGreaterThan(QUERIES * 50L);
  }

  /**
   * The bound is checked on the best of several windows, not on one (issue #16150). A miss is scored by kernels written with the
   * Vector API, which allocates a vector object per operation until C2 has compiled them: tens of KB per candidate, so a few
   * percent of the calls running outside C2 code (a late compilation or a deoptimization, in a JVM shared with the whole suite)
   * take a window over the bound with nothing wrong in the miss path. That is over once C2 has caught up, while a vector allocated
   * per candidate shows in every window. Do not raise the bound to fix a red run: above 2 KB it would check nothing.
   */
  @Test
  void aMissDoesNotAllocateAVectorPerCandidate() {
    // Without per-thread allocation accounting both samples read -1 and the bound below would hold without measuring anything
    final ThreadMXBean mx = allocationMeter();
    assumeTrue(mx.isThreadAllocatedMemorySupported(), "the JVM does not measure per-thread allocation");
    if (!mx.isThreadAllocatedMemoryEnabled())
      mx.setThreadAllocatedMemoryEnabled(true);

    final float[][] vectors = createIndex();

    // 100 slots for 2,000 vectors: nearly every candidate is read from its page. The row was dequantized into a new float[512]
    // (2 KB), after a new byte[512], and wrapped for every one of them
    final List<Run> windows = onIndex(100, vectors, index -> {
      final List<Run> measured = new ArrayList<>();
      Run window;
      do {
        window = search(index, vectors);
        assertThat(window.fetches()).as("vectors read from their page").isGreaterThan(QUERIES * 50L);
        measured.add(window);
      } while (window.bytesPerFetch() >= MAX_BYTES && measured.size() < MAX_WINDOWS);
      return measured;
    });
    // The loop stops at the first window under the bound, so the last one is the smallest that matters
    assertThat(windows.getLast().bytesPerFetch()).as("bytes allocated per vector read from its page, windows: %s", windows)
        .isNotNegative().isLessThan(MAX_BYTES);
  }

  private float[][] createIndex() {
    final Random rnd = new Random(77);
    final float[][] vectors = new float[NUM_VECTORS][DIMENSIONS];
    for (int i = 0; i < NUM_VECTORS; i++)
      for (int d = 0; d < DIMENSIONS; d++)
        vectors[i][d] = (float) rnd.nextGaussian();

    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
      try (final Database db = factory.create()) {
        db.transaction(() -> {
          final var type = db.getSchema().createDocumentType("Doc");
          type.createProperty("id", Type.INTEGER);
          type.createProperty("vector", Type.ARRAY_OF_FLOATS);
          db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
              + ", \"similarity\": \"COSINE\", \"quantization\": \"INT8\" }");
        });
        db.begin();
        for (int i = 0; i < NUM_VECTORS; i++) {
          db.newDocument("Doc").set("id", i).set("vector", vectors[i]).save();
          if (i % 500 == 499) {
            db.commit();
            db.begin();
          }
        }
        db.commit();
      }
    }
    return vectors;
  }

  private Run searchWith(final int searchCacheSize, final float[][] vectors) {
    return onIndex(searchCacheSize, vectors, index -> search(index, vectors));
  }

  private <T> T onIndex(final int searchCacheSize, final float[][] vectors, final Function<LSMVectorIndex, T> action) {
    GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_SIZE.setValue(searchCacheSize);
    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
      try (final Database db = factory.open()) {
        final LSMVectorIndex index = (LSMVectorIndex) db.getSchema().getType("Doc")
            .getPolymorphicIndexByProperties("vector").getIndexesOnBuckets()[0];
        // THE FIRST SEARCH LOADS OR BUILDS THE GRAPH; THE NEXT ONES WARM THE CODE
        for (int i = 0; i < 10; i++)
          index.findNeighborsFromVector(vectors[1000 + i], K, EF_SEARCH);
        return action.apply(index);
      }
    }
  }

  private static Run search(final LSMVectorIndex index, final float[][] vectors) {
    final List<List<Pair<RID, Float>>> answers = new ArrayList<>(QUERIES);
    final ThreadMXBean mx = allocationMeter();
    final long fetchesBefore = fetches(index);
    final long bytesBefore = mx.getCurrentThreadAllocatedBytes();
    for (int i = 0; i < QUERIES; i++)
      answers.add(index.findNeighborsFromVector(vectors[i * 7], K, EF_SEARCH));
    final long bytesAfter = mx.getCurrentThreadAllocatedBytes();
    return new Run(answers, fetches(index) - fetchesBefore, bytesBefore < 0 || bytesAfter < 0 ? -1 : bytesAfter - bytesBefore);
  }

  private static ThreadMXBean allocationMeter() {
    return (ThreadMXBean) ManagementFactory.getThreadMXBean();
  }

  private static long fetches(final LSMVectorIndex index) {
    final Map<String, Long> stats = index.getStats();
    return stats.getOrDefault("vectorFetchFromQuantized", 0L);
  }
}
