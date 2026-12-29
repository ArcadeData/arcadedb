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
import com.sun.management.ThreadMXBean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.management.ManagementFactory;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The edge buffers of a {@link GraphBatch} take the room the edges handed to it need: the batch size is the number of edges
 * after which it flushes, not an amount of memory it sets aside when it is built.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GraphBatchBufferSizingTest extends TestHelper {

  /** Well above what loading a few edges allocates. */
  private static final long ALLOCATION_BUDGET = 64L * 1024 * 1024;
  private static final int  VERTICES          = 200;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE Stored");
    database.command("sql", "CREATE EDGE TYPE Light LIGHTWEIGHT");
    database.command("sql", "CREATE EDGE TYPE OneWay UNIDIRECTIONAL");
  }

  @Test
  void aLargeBatchSizeSetsNothingAsideForEdgesThatHaveNotArrived() {
    final RID[] vertices = createVertices(2);

    final long before = allocatedByThisThread();
    try (final GraphBatch batch = database.batch().withBatchSize(5_000_000).withParallelFlush(false).build()) {
      batch.newEdge(vertices[0], "Stored", vertices[1]);
    }

    assertThat(allocatedByThisThread() - before).as("bytes allocated by a load of one edge").isLessThan(ALLOCATION_BUDGET);
    assertThat(database.countType("Stored", false)).isEqualTo(1);
  }

  @Test
  void aLargeExpectedEdgeCountSetsNothingAsideForEdgesThatHaveNotArrived() {
    final RID[] vertices = createVertices(2);

    final long before = allocatedByThisThread();
    try (final GraphBatch batch = database.batch().withExpectedEdgeCount(5_000_000).withParallelFlush(false).build()) {
      batch.newEdge(vertices[0], "Stored", vertices[1]);
    }

    assertThat(allocatedByThisThread() - before).as("bytes allocated by a load of one edge").isLessThan(ALLOCATION_BUDGET);
    assertThat(database.countType("Stored", false)).isEqualTo(1);
  }

  @Test
  void theLargestBatchSizeIsAccepted() {
    final RID[] vertices = createVertices(2);

    try (final GraphBatch batch = database.batch().withBatchSize(Integer.MAX_VALUE).build()) {
      batch.newEdge(vertices[0], "Stored", vertices[1], "n", 1);
    }

    assertThat(database.countType("Stored", false)).isEqualTo(1);
    assertThat(vertices[1].asVertex().countEdges(Vertex.DIRECTION.IN, "Stored")).isEqualTo(1);
  }

  /**
   * Enough edges to grow the buffers several times before the first flush, up to a batch size that is not a doubling of
   * where they start, and to fill them again after it: every edge keeps its type, endpoints and properties.
   */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void edgesBeyondTheStartingRoomKeepTypeEndpointsAndProperties(final boolean parallelFlush) {
    final int edges = 30_000;
    final RID[] vertices = createVertices(VERTICES);

    try (final GraphBatch batch = database.batch().withBatchSize(11_000).withParallelFlush(parallelFlush).build()) {
      for (int i = 0; i < edges; i++) {
        final RID from = vertices[i % VERTICES];
        final RID to = vertices[(i * 7 + 3) % VERTICES];
        switch (i % 3) {
        case 0 -> batch.newEdge(from, "Stored", to, "n", i);
        case 1 -> batch.newEdge(from, "Light", to);
        default -> batch.newEdge(from, "OneWay", to, "n", i);
        }
        assertThat(batch.getBufferedEdgeCount()).isLessThan(11_000);
      }
    }

    final int perType = edges / 3;
    assertThat(database.countType("Stored", false)).isEqualTo(perType);
    assertThat(database.countType("OneWay", false)).isEqualTo(perType);

    database.transaction(() -> {
      long storedOut = 0;
      long storedIn = 0;
      long lightOut = 0;
      long lightIn = 0;
      long oneWayOut = 0;
      for (final RID rid : vertices) {
        final Vertex vertex = rid.asVertex();
        storedOut += vertex.countEdges(Vertex.DIRECTION.OUT, "Stored");
        storedIn += vertex.countEdges(Vertex.DIRECTION.IN, "Stored");
        lightOut += vertex.countEdges(Vertex.DIRECTION.OUT, "Light");
        lightIn += vertex.countEdges(Vertex.DIRECTION.IN, "Light");
        oneWayOut += vertex.countEdges(Vertex.DIRECTION.OUT, "OneWay");

        for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.OUT, "Stored", "OneWay")) {
          final int n = edge.getInteger("n");
          assertThat(edge.getTypeName()).isEqualTo(n % 3 == 0 ? "Stored" : "OneWay");
          assertThat(edge.getOut()).isEqualTo(vertices[n % VERTICES]);
          assertThat(edge.getIn()).isEqualTo(vertices[(n * 7 + 3) % VERTICES]);
        }
      }
      assertThat(storedOut).isEqualTo(perType);
      assertThat(storedIn).isEqualTo(perType);
      assertThat(lightOut).isEqualTo(perType);
      assertThat(lightIn).isEqualTo(perType);
      assertThat(oneWayOut).isEqualTo(perType);
    });
  }

  private RID[] createVertices(final int count) {
    final RID[] vertices = new RID[count];
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        vertices[i] = database.newVertex("V").save().getIdentity();
    });
    return vertices;
  }

  private static long allocatedByThisThread() {
    return ((ThreadMXBean) ManagementFactory.getThreadMXBean()).getCurrentThreadAllocatedBytes();
  }
}
