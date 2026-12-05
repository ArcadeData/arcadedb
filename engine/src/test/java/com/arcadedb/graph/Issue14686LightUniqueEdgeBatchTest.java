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
import com.arcadedb.exception.DuplicatedKeyException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14686: GraphBatch stored a second edge of a LIGHTWEIGHT UNIQUE type over the same ordered pair when the first edge was
 * already in the database or in an earlier flush. It compared the edges of one flush only.
 */
class Issue14686LightUniqueEdgeBatchTest extends TestHelper {
  private RID a;
  private RID b;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().buildVertexType().withName("V").create();
      database.getSchema().buildEdgeType().withName("Unique").withLightweight(true).withUnique(true).create();
      database.getSchema().buildEdgeType().withName("Plain").withLightweight(true).create();
      a = database.newVertex("V").save().getIdentity();
      b = database.newVertex("V").save().getIdentity();
    });
  }

  @Test
  void batchRefusesAnEdgeTheSourceAlreadyHolds() {
    database.transaction(() -> a.asVertex().newEdge("Unique", b.asVertex()));

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(a, "Unique", b);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    assertThat(outDegree("Unique")).isEqualTo(1);
  }

  @Test
  void batchRefusesAnEdgeAnEarlierFlushStored() {
    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(a, "Unique", b);
        batch.flush();
        batch.newEdge(a, "Unique", b);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    assertThat(outDegree("Unique")).isEqualTo(1);
  }

  @Test
  void batchStillStoresADuplicateOfATypeThatIsNotUnique() {
    database.transaction(() -> a.asVertex().newEdge("Plain", b.asVertex()));

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(a, "Plain", b);
      batch.flush();
    }

    assertThat(outDegree("Plain")).isEqualTo(2);
  }

  @Test
  void batchStoresAUniqueEdgeToAnotherDestination() {
    final RID[] c = new RID[1];
    database.transaction(() -> {
      c[0] = database.newVertex("V").save().getIdentity();
      a.asVertex().newEdge("Unique", b.asVertex());
    });

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(a, "Unique", c[0]);
      batch.flush();
    }

    assertThat(outDegree("Unique")).isEqualTo(2);
  }

  private long outDegree(final String edgeType) {
    final long[] n = new long[1];
    database.transaction(() -> n[0] = a.asVertex().countEdges(Vertex.DIRECTION.OUT, edgeType));
    return n[0];
  }
}
