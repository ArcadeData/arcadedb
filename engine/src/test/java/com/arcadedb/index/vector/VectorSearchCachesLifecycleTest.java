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

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins when the search caches and the searcher pool of a vector index are released, and what {@code getStats()} reports about
 * them, so moving them out of {@link LSMVectorIndex} (#15592, step 2) cannot change either unnoticed.
 */
class VectorSearchCachesLifecycleTest extends TestHelper {
  private static final int VECTORS = 500;

  private final List<RID>     rids    = new ArrayList<>();
  private final List<float[]> vectors = new ArrayList<>();

  @Test
  void closingTheDatabaseEmptiesTheSearcherPool() {
    final LSMVectorIndex index = searchedIndex("NONE", 16);
    assertThat(index.searchCaches().getSearcherPool().size()).as("precondition: searches pooled a searcher").isPositive();

    reopenDatabase();

    assertThat(index.searchCaches().getSearcherPool().size()).as("the closed index keeps no searcher").isZero();
  }

  @Test
  void droppingTheIndexReleasesTheSearchCachesAndThePool() {
    final LSMVectorIndex index = searchedIndex("NONE", 16);
    assertThat(index.searchCaches().getSearcherPool().size()).as("precondition: searches pooled a searcher").isPositive();
    assertThat(index.searchCaches().vectorCacheHeld()).as("precondition: searches made the vector cache resident").isNotNull();

    database.getSchema().dropIndex("V[emb]");

    assertThat(index.searchCaches().getSearcherPool().size()).as("the dropped index keeps no searcher").isZero();
    assertThat(index.searchCaches().vectorCacheHeld()).as("the dropped index keeps no vector cache").isNull();
    assertThat(index.searchCaches().binaryCodesHeld()).as("the dropped index keeps no binary codes").isNull();
  }

  @Test
  void theStatsReportTheSearchCachesAndThePool() {
    final Map<String, Long> stats = searchedIndex("NONE", 16).getStats();

    assertThat(stats.get("searchVectorCacheCapacity")).isPositive();
    assertThat(stats.get("searchBinaryCodeCacheCapacity")).isZero();
    assertThat(stats.get("pooledGraphSearchers")).isPositive();
    assertThat(stats.get("vectorCacheHits") + stats.get("vectorCacheMisses")).isPositive();
  }

  @Test
  void aBinaryIndexReportsItsCodeCache() {
    final Map<String, Long> stats = searchedIndex("BINARY", 64).getStats();

    assertThat(stats.get("searchBinaryCodeCacheCapacity")).isPositive();
  }

  @Test
  void aDeletedVectorLeavesTheBinaryCodes() {
    final LSMVectorIndex index = searchedIndex("BINARY", 64);
    index.findNeighborsFromVector(vectors.get(42), 5);
    final BinaryCodeCache codes = index.searchCaches().getSearchBinaryCodes();
    final int before = codes.size();

    database.transaction(() -> database.lookupByRID(rids.get(42), true).delete());

    assertThat(codes.size()).as("the deleted vector's code left the cache").isEqualTo(before - 1);
  }

  private LSMVectorIndex searchedIndex(final String quantization, final int dimensions) {
    database.command("sql", "CREATE VERTEX TYPE V BUCKETS 1").close();
    database.command("sql", "CREATE PROPERTY V.emb ARRAY_OF_FLOATS").close();
    database.command("sql", "CREATE INDEX ON V (emb) LSM_VECTOR METADATA { \"dimensions\": " + dimensions
        + ", \"similarity\": \"COSINE\", \"quantization\": \"" + quantization + "\" }").close();

    final Random random = new Random(15592);
    database.transaction(() -> {
      for (int i = 0; i < VECTORS; i++) {
        final float[] v = new float[dimensions];
        for (int d = 0; d < dimensions; d++)
          v[d] = random.nextFloat() * 2 - 1;
        vectors.add(v);
        rids.add(database.newVertex("V").set("emb", v).save().getIdentity());
      }
    });

    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();
    for (int q = 0; q < 5; q++)
      index.findNeighborsFromVector(vectors.get(q * 7), 5);
    return index;
  }
}
