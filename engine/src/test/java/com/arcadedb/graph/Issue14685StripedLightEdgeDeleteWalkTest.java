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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14685: a SQL DELETE on a LIGHTWEIGHT edge type that walks the striped list of a super-node deleted fewer twins (same
 * type, same pair) than it matched when the twins were in more than one generation of the list. The walk gives the twins newest
 * generation first, and the removal took the oldest twin first, so the walk missed the twin it gave.
 */
class Issue14685StripedLightEdgeDeleteWalkTest extends TestHelper {
  // Large enough that the generation 0 chain has more than one segment, which is when the walk misses a twin
  private static final int THRESHOLD = 64;
  private static final int GENERATIONS = 3;

  private RID hub;
  private RID x;
  private RID other;

  @BeforeEach
  void createVertices() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, THRESHOLD);
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT").close();
    database.transaction(() -> {
      hub = database.newVertex("V").set("n", "hub").save().getIdentity();
      x = database.newVertex("V").set("n", "x").save().getIdentity();
      other = database.newVertex("V").set("n", "o").save().getIdentity();
    });
  }

  @Test
  void deleteThroughTheStripedIncomingListRemovesEveryTwin() {
    createTwins(x, hub, Vertex.DIRECTION.IN);

    assertDeletes("DELETE FROM L WHERE @in = " + hub + " AND @out = " + x, x, hub);
  }

  @Test
  void deleteThroughTheStripedOutgoingListRemovesEveryTwin() {
    createTwins(hub, x, Vertex.DIRECTION.OUT);

    assertDeletes("DELETE FROM L WHERE @out = " + hub + " AND @in = " + x, hub, x);
  }

  @Test
  void deleteThroughTheOtherEndpointStillRemovesEveryTwin() {
    createTwins(x, hub, Vertex.DIRECTION.IN);

    assertDeletes("DELETE FROM L WHERE @out = " + x + " AND @in = " + hub, x, hub);
  }

  /** One twin from -> to in each generation of the striped list of the hub, with enough other edges in between. */
  private void createTwins(final RID from, final RID to, final Vertex.DIRECTION stripedDirection) {
    for (int g = 0; g < GENERATIONS; g++)
      database.transaction(() -> {
        from.asVertex().newEdge("L", to.asVertex());
        for (int i = 0; i < THRESHOLD * 4; i++)
          if (stripedDirection == Vertex.DIRECTION.IN)
            other.asVertex().newEdge("L", hub.asVertex());
          else
            hub.asVertex().newEdge("L", other.asVertex());
      });

    final VertexInternal vertex = (VertexInternal) hub.asVertex();
    final RID head = stripedDirection == Vertex.DIRECTION.IN ? vertex.getInEdgesHeadChunk() : vertex.getOutEdgesHeadChunk();
    assertThat(((StripeDirectory) database.lookupByRID(head, true)).getGenerationCount() > 1).isTrue();
    assertThat(countTwins(from, to)).isEqualTo(GENERATIONS);
  }

  private void assertDeletes(final String delete, final RID from, final RID to) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", delete)) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(GENERATIONS);
      }
    });

    assertThat(countTwins(from, to)).isZero();
    // only the twins are gone: the other edges of the super-node stay
    assertThat(from.asVertex().countEdges(Vertex.DIRECTION.OUT, "L") + to.asVertex().countEdges(Vertex.DIRECTION.IN, "L"))
        .isEqualTo((long) GENERATIONS * THRESHOLD * 4);
  }

  private long countTwins(final RID from, final RID to) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM L WHERE @out = " + from + " AND @in = " + to)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
