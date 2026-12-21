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

import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The heap gate of a search-triggered graph build judges the number of vectors the build walks. After an ingest with no graph
 * yet, the vectors are in the location index and in the delta buffer, and the scope added the two, so a build over N vectors
 * was judged (and refused, or its cache cut) as a build over 2N.
 */
class SearchBuildScopeCountTest extends TestHelper {
  private static final int DIMENSIONS = 16;
  private static final int VECTORS    = 1_200;
  private static final long MB        = 1024L * 1024L;

  @Test
  void aBuildOverFreshlyIngestedVectorsIsJudgedOnTheirNumber() {
    final Object mutations = GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.getValue();
    final Object inactivity = GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.getValue();
    // Only the search may decide to build
    GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.setValue(Integer.MAX_VALUE);
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(0);
    try {
      database.command("sql", "create vertex type Doc");
      database.command("sql", "create property Doc.embedding ARRAY_OF_FLOATS");
      database.command("sql", "create index on Doc (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
          + ", similarity: 'EUCLIDEAN'}");
      final Random random = new Random(5);
      database.transaction(() -> {
        for (int i = 0; i < VECTORS; i++)
          database.newVertex("Doc").set("embedding", vector(random)).save();
      });

      final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[embedding]"))
          .getIndexesOnBuckets()[0];
      assertThat(index.getStats().get("graphNodeCount")).as("precondition: no graph yet").isZero();

      // About 1.3 MB for the graph of these vectors: 1 MB and nothing to reclaim refuses it, and the message names its size
      index.rebuildPolicy().pinSearchBuildHeapReadingForTest(MB, 0L);
      final Throwable refused = catchThrowable(() -> index.findNeighborsFromVector(vector(random), 5, 64));
      assertThat(refused).isInstanceOf(VectorGraphBuildRefusedException.class);
      assertThat(refused.getMessage()).contains("built over " + VECTORS + " vectors");
    } finally {
      GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.setValue(mutations);
      GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(inactivity);
    }
  }

  private static float[] vector(final Random random) {
    final float[] vector = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      vector[d] = (float) random.nextGaussian();
    return vector;
  }
}
