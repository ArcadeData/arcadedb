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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.schema.LocalEdgeType;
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

  /** Several edges of one source in a flush take the one-walk path: the duplicate is neither the first nor the last of them. */
  @Test
  void batchRefusesADuplicateAmongSeveralEdgesOfOneSource() {
    final RID[] v = newVertices(3);
    database.transaction(() -> a.asVertex().newEdge("Unique", b.asVertex()));

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(a, "Unique", v[0]);
        batch.newEdge(a, "Unique", b);
        batch.newEdge(a, "Unique", v[1]);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    // the refused flush wrote none of its edges, the valid ones included
    assertThat(outDegree("Unique")).isEqualTo(1);
    assertThat(inDegree(v[0], "Unique")).isZero();
    assertThat(inDegree(v[1], "Unique")).isZero();
  }

  /** The head an earlier flush wrote, with several edges and several flushes in front of the duplicate. */
  @Test
  void batchRefusesADuplicateOfAnEarlierFlushAmongSeveralEdges() {
    final RID[] v = newVertices(4);

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(a, "Unique", v[0]);
        batch.newEdge(a, "Unique", v[1]);
        batch.flush();
        batch.newEdge(a, "Unique", v[2]);
        batch.flush();
        batch.newEdge(a, "Unique", v[3]);
        batch.newEdge(a, "Unique", v[1]);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    assertThat(outDegree("Unique")).isEqualTo(3);
  }

  /** Same, through the parallel connect, which hands its heads to the deferred heads at the end of the flush. */
  @Test
  void batchRefusesADuplicateOfAnEarlierParallelFlush() {
    final RID[] v = newVertices(2);

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).withParallelFlush(true).build()) {
        batch.newEdge(a, "Unique", v[0]);
        batch.newEdge(b, "Unique", v[0]);
        batch.flush();
        batch.newEdge(b, "Unique", v[1]);
        batch.newEdge(a, "Unique", v[0]);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    assertThat(outDegree("Unique")).isEqualTo(1);
  }

  /**
   * The hint vouches for the source as it was when the batch got its first edge: an earlier flush of the batch can still
   * have written the edge, so the hint does not skip the head that flush left.
   */
  @Test
  void theNoOutEdgesHintDoesNotHideAnEarlierFlush() {
    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdgeWithHints(a, "Unique", b, GraphBatch.SOURCE_HAS_NO_OUT_EDGES);
        batch.flush();
        batch.newEdgeWithHints(a, "Unique", b, GraphBatch.SOURCE_HAS_NO_OUT_EDGES);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    assertThat(outDegree("Unique")).isEqualTo(1);
  }

  /** A vertex the batch created has no stored list, so only the edges of the batch itself are compared. */
  @Test
  void batchRefusesADuplicateOnAVertexItCreated() {
    final RID[] created = new RID[1];
    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        created[0] = batch.createVertices("V", 1)[0];
        batch.newEdge(created[0], "Unique", b);
        batch.newEdge(created[0], "Unique", a);
        batch.flush();
        batch.newEdge(created[0], "Unique", a);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    // the first flush is committed and stays, the refused one added nothing to it
    assertThat(outDegree(created[0], "Unique")).isEqualTo(2);
  }

  /** Two LIGHTWEIGHT UNIQUE types in one flush: each is compared with the stored edges of its own type only. */
  @Test
  void twoUniqueTypesInOneFlushAreCheckedEachAgainstItsOwnEdges() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Unique2").withLightweight(true).withUnique(true)
        .create());
    final RID[] v = newVertices(2);
    database.transaction(() -> {
      a.asVertex().newEdge("Unique", b.asVertex());
      a.asVertex().newEdge("Unique2", v[0].asVertex());
    });

    // the pair each type holds through the OTHER type is no duplicate: the one walk for both types, then the single probe
    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(a, "Unique", v[0]);
      batch.newEdge(a, "Unique2", b);
      batch.flush();
      batch.newEdge(a, "Unique2", v[1]);
      batch.flush();
    }
    assertThat(outDegree("Unique")).isEqualTo(2);
    assertThat(outDegree("Unique2")).isEqualTo(3);

    // the second type of the flush is refused as the first is
    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(a, "Unique", v[1]);
        batch.newEdge(a, "Unique2", v[0]);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);
    assertThat(outDegree("Unique")).isEqualTo(2);
    assertThat(outDegree("Unique2")).isEqualTo(3);
  }

  /**
   * UNIQUE is read at every flush, as the comparison inside a flush reads it: a type declared UNIQUE while the batch is open
   * is checked against the stored edges from the next flush on.
   */
  @Test
  void aTypeDeclaredUniqueWhileTheBatchIsOpenIsChecked() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Late").withLightweight(true).create());

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(a, "Late", b);
        batch.flush();
        ((LocalEdgeType) database.getSchema().getType("Late")).setUnique(true);
        batch.newEdge(a, "Late", b);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);

    assertThat(outDegree("Late")).isEqualTo(1);
  }

  /** The same far end through another type, lightweight or not UNIQUE, is not a duplicate. */
  @Test
  void anEdgeOfAnotherTypeToTheSameDestinationIsNoDuplicate() {
    final RID[] v = newVertices(3);
    database.transaction(() -> {
      a.asVertex().newEdge("Plain", b.asVertex());
      a.asVertex().newEdge("Unique", v[0].asVertex());
    });

    // one Unique edge of the source in the flush: the single probe
    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(a, "Unique", b);
      batch.newEdge(a, "Plain", v[0]);
      batch.newEdge(a, "Plain", v[1]);
      batch.flush();
    }
    // two: the one walk, over a list where v[1] is reached by a Plain edge
    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(a, "Unique", v[1]);
      batch.newEdge(a, "Unique", v[2]);
      batch.flush();
    }

    assertThat(outDegree("Unique")).isEqualTo(4);
    assertThat(outDegree("Plain")).isEqualTo(3);
  }

  /** A promoted source keeps its list in stripes: the probe narrowed to the stripe of the destination still finds the edge. */
  @Test
  void batchRefusesAnEdgeAStripedSourceAlreadyHolds() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 8);
    final RID[] v = newVertices(40);
    database.transaction(() -> {
      for (final RID rid : v)
        a.asVertex().newEdge("Plain", rid.asVertex());
      a.asVertex().newEdge("Unique", b.asVertex());
    });
    assertThat(database.lookupByRID(((VertexInternal) a.asVertex()).getOutEdgesHeadChunk(), true))
        .isInstanceOf(StripeDirectory.class);

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(a, "Unique", v[0]);
        batch.newEdge(a, "Unique", b);
        batch.flush();
      }
    }).isInstanceOf(DuplicatedKeyException.class);
    assertThat(outDegree("Unique")).isEqualTo(1);

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(a, "Unique", v[0]);
      batch.newEdge(a, "Unique", v[1]);
      batch.flush();
    }
    assertThat(outDegree("Unique")).isEqualTo(3);
  }

  private RID[] newVertices(final int count) {
    final RID[] rids = new RID[count];
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        rids[i] = database.newVertex("V").save().getIdentity();
    });
    return rids;
  }

  private long outDegree(final String edgeType) {
    return outDegree(a, edgeType);
  }

  private long outDegree(final RID vertex, final String edgeType) {
    final long[] n = new long[1];
    database.transaction(() -> n[0] = vertex.asVertex().countEdges(Vertex.DIRECTION.OUT, edgeType));
    return n[0];
  }

  private long inDegree(final RID vertex, final String edgeType) {
    final long[] n = new long[1];
    database.transaction(() -> n[0] = vertex.asVertex().countEdges(Vertex.DIRECTION.IN, edgeType));
    return n[0];
  }
}
