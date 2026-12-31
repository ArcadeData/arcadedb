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
package com.arcadedb.graph;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Random;

/**
 * What the stored-list check of #14686 costs a {@link GraphBatch} load: the same edges loaded into a LIGHTWEIGHT type and into
 * a LIGHTWEIGHT UNIQUE one, for the two shapes that matter. A hub receives all its edges from one source over many flushes,
 * so every flush walks the list the earlier ones wrote, about degree^2 / (2 * batchSize) entries in all. A flat graph spreads
 * the same number of edges over many sources of low degree, in random order, so a source is read once per flush that carries
 * one of its edges and its list is short.
 * <p>
 * Not a correctness test: it asserts nothing and prints the elapsed times. Tagged so the regular build skips it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Tag("benchmark")
class LightUniqueEdgeBatchBenchmark extends TestHelper {
  private static final int EDGES       = 200_000;
  private static final int BATCH_SIZE  = 10_000;
  private static final int FLAT_DEGREE = 10;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().buildVertexType().withName("V").create();
      database.getSchema().buildEdgeType().withName("Unique").withLightweight(true).withUnique(true).create();
      database.getSchema().buildEdgeType().withName("Plain").withLightweight(true).create();
    });
  }

  @Test
  void hubAndFlatLoads() {
    final RID[] destinations = newVertices(EDGES);

    // warm-up, then the measured runs: each run loads into sources of its own
    hub("Plain", destinations);
    hub("Unique", destinations);
    flat("Plain", destinations);
    flat("Unique", destinations);

    final long hubPlain = hub("Plain", destinations);
    final long hubUnique = hub("Unique", destinations);
    final long flatPlain = flat("Plain", destinations);
    final long flatUnique = flat("Unique", destinations);

    System.out.println(String.format(
        "GraphBatch, %d lightweight edges, batchSize %d - hub (1 source): plain %d ms, UNIQUE %d ms - flat (%d sources of degree %d): plain %d ms, UNIQUE %d ms",
        EDGES, BATCH_SIZE, hubPlain, hubUnique, EDGES / FLAT_DEGREE, FLAT_DEGREE, flatPlain, flatUnique));
  }

  /** One source, an edge to every destination. */
  private long hub(final String edgeType, final RID[] destinations) {
    final RID source = newVertices(1)[0];
    final long begin = System.nanoTime();
    try (final GraphBatch batch = GraphBatch.builder(database).withBatchSize(BATCH_SIZE).build()) {
      for (final RID destination : destinations)
        batch.newEdge(source, edgeType, destination);
    }
    return (System.nanoTime() - begin) / 1_000_000;
  }

  /** Many sources of low degree, their edges in random order so that a source spans several flushes. */
  private long flat(final String edgeType, final RID[] destinations) {
    final RID[] sources = newVertices(EDGES / FLAT_DEGREE);
    final int[] order = new int[EDGES];
    for (int i = 0; i < EDGES; i++)
      order[i] = i;
    final Random random = new Random(14686);
    for (int i = EDGES - 1; i > 0; i--) {
      final int j = random.nextInt(i + 1);
      final int swap = order[i];
      order[i] = order[j];
      order[j] = swap;
    }

    final long begin = System.nanoTime();
    try (final GraphBatch batch = GraphBatch.builder(database).withBatchSize(BATCH_SIZE).build()) {
      // edge i leaves source i / degree for destination i: no pair is repeated
      for (final int i : order)
        batch.newEdge(sources[i / FLAT_DEGREE], edgeType, destinations[i]);
    }
    return (System.nanoTime() - begin) / 1_000_000;
  }

  private RID[] newVertices(final int count) {
    final RID[] rids = new RID[count];
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        rids[i] = database.newVertex("V").save().getIdentity();
    });
    return rids;
  }
}
