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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.WorkGuard;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a layer keeps of the paths to a vertex answers, for every choice of relationships the next hops can take, whether one of all the
 * paths it was given is left: checked against the paths themselves.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class DistinctEndsLayerTest {
  private static final int VERTEX = 3;

  @Test
  void theKeptPathsAnswerForAllOfThem() {
    final Random random = new Random(42);
    for (int round = 0; round < 4_000; round++) {
      final int edgesPerPath = 1 + random.nextInt(4);
      final int hopsLeft = 1 + random.nextInt(3);
      final int relationships = 3 + random.nextInt(5);
      final DistinctEndsLayer layer = layer(edgesPerPath, hopsLeft);
      final List<long[]> given = new ArrayList<>();
      for (int i = random.nextInt(25); i >= 0; i--) {
        final long[] path = new long[edgesPerPath * DistinctEndsLayer.EDGE_LONGS];
        for (int e = 0; e < edgesPerPath; e++) {
          path[e * DistinctEndsLayer.EDGE_LONGS] = random.nextInt(6) == 0 ? DistinctEndsLayer.NO_EDGE : 1;
          path[e * DistinctEndsLayer.EDGE_LONGS + 1] = random.nextInt(relationships);
        }
        given.add(path);
        layer.add(VERTEX, path);
      }

      assertThat(layer.size()).isEqualTo(1);
      assertThat(layer.vertexId(0)).isEqualTo(VERTEX);
      final boolean free = layer.count(0) == DistinctEndsLayer.FREE;
      assertThat(layer.isSettled(VERTEX)).isEqualTo(free);
      final List<long[]> kept = new ArrayList<>();
      for (int i = 0; i < layer.count(0); i++) {
        final long[] path = new long[layer.width()];
        System.arraycopy(layer.paths(0), i * layer.width(), path, 0, layer.width());
        kept.add(path);
      }
      for (int taken = 0; taken < 1 << relationships; taken++)
        if (Integer.bitCount(taken) <= hopsLeft)
          assertThat(free || leavesOne(kept, taken)).as("round %d, taken %s", round, Integer.toBinaryString(taken))
              .isEqualTo(leavesOne(given, taken));
    }
  }

  /** The number of kept paths is bounded by the hops, C(p + q, p), however many paths there are. */
  @Test
  void theKeptPathsDoNotGrowWithThePaths() {
    final Random random = new Random(7);
    final DistinctEndsLayer layer = layer(3, 2);
    // Every path goes through one relationship, so that the vertex is never free
    for (int i = 0; i < 20_000; i++) {
      final long[] path = new long[3 * DistinctEndsLayer.EDGE_LONGS];
      for (int e = 0; e < 3; e++) {
        path[e * DistinctEndsLayer.EDGE_LONGS] = 1;
        path[e * DistinctEndsLayer.EDGE_LONGS + 1] = e == 0 ? 0 : 1 + random.nextInt(1_000);
      }
      layer.add(VERTEX, path);
    }
    assertThat(layer.count(0)).isBetween(1, 10);
  }

  @Test
  void aClearedLayerForgetsItsVertices() {
    final DistinctEndsLayer layer = layer(0, 0);
    layer.add(VERTEX, new long[0]);
    assertThat(layer.isSettled(VERTEX)).isTrue();
    layer.clear();
    assertThat(layer.size()).isZero();
    assertThat(layer.isSettled(VERTEX)).isFalse();
    assertThat(layer.isSettled(1_000)).isFalse();
  }

  private static DistinctEndsLayer layer(final int edgesPerPath, final int hopsLeft) {
    final DistinctEndsLayer layer = new DistinctEndsLayer(edgesPerPath, hopsLeft, OperationHeapLimit.of((Database) null, "test"),
        WorkGuard.forCommandDeadline(null));
    layer.clear();
    return layer;
  }

  private static boolean leavesOne(final List<long[]> paths, final int taken) {
    for (final long[] path : paths) {
      boolean met = false;
      for (int i = 0; i < path.length; i += DistinctEndsLayer.EDGE_LONGS)
        met |= path[i] != DistinctEndsLayer.NO_EDGE && (taken & 1 << path[i + 1]) != 0;
      if (!met)
        return true;
    }
    return false;
  }
}
