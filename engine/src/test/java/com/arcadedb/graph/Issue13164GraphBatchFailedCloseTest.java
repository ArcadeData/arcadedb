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
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// Regression: #13164
/**
 * Issue #13164: {@link GraphBatch#close()} ran the deferred incoming connect pass and then the pass that writes the head pointers
 * of the vertices' edge lists in one sequence, so a failure of the first skipped the second. The edges already flushed stayed
 * committed but no vertex reached them, the valid ones included, in either direction.
 * <p>
 * close() now writes the head pointers whatever the connect pass did, as {@link GraphBatch#abandon()} does since #13163, and still
 * throws the failure. A vertex that is gone by then is skipped instead of failing the pass for every other vertex. What is left is
 * a half-edge at most (reachable from its source, missing from its target's incoming list), which {@code CHECK DATABASE FIX}
 * repairs, instead of edges no vertex reaches.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13164GraphBatchFailedCloseTest extends TestHelper {
  private static final String NODE = "Node13164";
  private static final String LINK = "Link13164";

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType(NODE);
    database.getSchema().createEdgeType(LINK);
  }

  /** A failed close() leaves the graph to repair: the test repairs it and checks the outcome itself. */
  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    return false;
  }

  /**
   * The issue's reproduction: an edge to a RID that is not a vertex makes the incoming connect pass fail. The valid edge written in
   * the same batch must stay reachable from its source.
   */
  @ParameterizedTest(name = "parallelFlush={0}, verticesOfTheBatch={1}")
  @CsvSource({ "true,true", "false,true", "true,false", "false,false" })
  void aFailedConnectPassStillWritesTheHeadPointers(final boolean parallelFlush, final boolean verticesOfTheBatch) {
    final RID[] existing = verticesOfTheBatch ? null : createVerticesOutsideTheBatch(2);
    final GraphBatch batch = database.batch().withParallelFlush(parallelFlush).build();
    final RID[] v = verticesOfTheBatch ? batch.createVertices(NODE, namedVertices(2)) : existing;

    batch.newEdge(v[0], LINK, v[1]);
    batch.newEdge(v[0], LINK, new RID(99, 0));

    assertThatThrownBy(batch::close).isInstanceOf(RecordNotFoundException.class);
    assertThat(database.isTransactionActive()).as("the failed close() must not leave its transaction on the thread").isFalse();
    assertNoEdgeIsUnreachable();

    assertThat(database.countType(LINK, true)).as("both edge records were committed by the flush").isEqualTo(2);
    database.transaction(() -> assertThat(outNeighbours(v[0])).as("the valid edge is reachable from its source").contains(v[1]));

    repairAndAssertClean();
    database.transaction(() -> {
      assertThat(outNeighbours(v[0])).as("after the repair v0 -> v1 is whole").containsExactly(v[1]);
      assertThat(inNeighbours(v[1])).as("after the repair v0 -> v1 is whole").containsExactly(v[0]);
    });
    assertAnotherBatchRuns();
  }

  /**
   * The source of a flushed edge is deleted before close(): the head pointer pass skips it instead of failing on it, so the other
   * vertices of the batch get their head pointers.
   */
  @ParameterizedTest(name = "parallelFlush={0}, verticesOfTheBatch={1}")
  @CsvSource({ "true,true", "false,true", "true,false", "false,false" })
  void aSourceDeletedBeforeCloseDoesNotCostTheOtherVerticesTheirEdges(final boolean parallelFlush,
      final boolean verticesOfTheBatch) {
    final RID[] existing = verticesOfTheBatch ? null : createVerticesOutsideTheBatch(4);
    final GraphBatch batch = database.batch().withParallelFlush(parallelFlush).build();
    final RID[] v = verticesOfTheBatch ? batch.createVertices(NODE, namedVertices(4)) : existing;

    batch.newEdge(v[0], LINK, v[1]);
    batch.newEdge(v[2], LINK, v[3]);
    batch.flush();
    // The head pointers of the sources are deferred to close(): the vertex of the second edge is gone by then
    database.transaction(() -> database.deleteRecord(v[2].asVertex(true)));

    // close() still reports the vertex it could not write, once the others are written
    assertThatThrownBy(batch::close).isInstanceOf(RecordNotFoundException.class).hasMessageContaining(v[2].toString());
    assertThat(database.isTransactionActive()).isFalse();
    assertNoEdgeIsUnreachable();

    database.transaction(() -> {
      assertThat(outNeighbours(v[0])).as("v0 -> v1 is reachable from v0").containsExactly(v[1]);
      assertThat(inNeighbours(v[1])).as("v0 -> v1 is reachable from v1").containsExactly(v[0]);
    });

    repairAndAssertClean();
    database.transaction(() -> {
      assertThat(outNeighbours(v[0])).containsExactly(v[1]);
      assertThat(inNeighbours(v[1])).containsExactly(v[0]);
    });
    assertAnotherBatchRuns();
  }

  /**
   * The target of a flushed edge is deleted before close(): the incoming connect pass fails on it, and the head pointer pass still
   * makes both edges reachable from their sources.
   */
  @ParameterizedTest(name = "parallelFlush={0}, verticesOfTheBatch={1}")
  @CsvSource({ "true,true", "false,true", "true,false", "false,false" })
  void aTargetDeletedBeforeCloseDoesNotCostTheSourcesTheirEdges(final boolean parallelFlush, final boolean verticesOfTheBatch) {
    final RID[] existing = verticesOfTheBatch ? null : createVerticesOutsideTheBatch(4);
    final GraphBatch batch = database.batch().withParallelFlush(parallelFlush).build();
    final RID[] v = verticesOfTheBatch ? batch.createVertices(NODE, namedVertices(4)) : existing;

    batch.newEdge(v[0], LINK, v[1]);
    batch.newEdge(v[2], LINK, v[3]);
    batch.flush();
    database.transaction(() -> database.deleteRecord(v[3].asVertex(true)));

    assertThatThrownBy(batch::close).isInstanceOf(RecordNotFoundException.class);
    assertThat(database.isTransactionActive()).isFalse();
    assertNoEdgeIsUnreachable();

    database.transaction(() -> {
      assertThat(outNeighbours(v[0])).as("v0 -> v1 is reachable from v0").containsExactly(v[1]);
      assertThat(outNeighbours(v[2])).as("v2 -> (deleted) is reachable from v2").hasSize(1);
    });

    repairAndAssertClean();
    database.transaction(() -> {
      assertThat(outNeighbours(v[0])).containsExactly(v[1]);
      assertThat(inNeighbours(v[1])).containsExactly(v[0]);
    });
    assertAnotherBatchRuns();
  }

  private Set<RID> outNeighbours(final RID vertex) {
    return neighbours(vertex, Vertex.DIRECTION.OUT);
  }

  private Set<RID> inNeighbours(final RID vertex) {
    return neighbours(vertex, Vertex.DIRECTION.IN);
  }

  private Set<RID> neighbours(final RID vertex, final Vertex.DIRECTION direction) {
    final Set<RID> result = new HashSet<>();
    for (final Iterator<Edge> it = vertex.asVertex(true).getEdges(direction, LINK).iterator(); it.hasNext(); ) {
      final Edge edge = it.next();
      result.add(direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut());
    }
    return result;
  }

  /** What the failed close() leaves is half-edges at most: every edge record it wrote is reached from a vertex. */
  private void assertNoEdgeIsUnreachable() {
    try (final ResultSet result = database.command("sql", "CHECK DATABASE")) {
      final Result row = result.next();
      assertThat(((Number) row.getProperty("unreachableEdgeRecords")).longValue()).as("unreachable edges: %s", row.toJSON()).isZero();
    }
  }

  /** CHECK DATABASE FIX repairs what the failed close() left, after which the graph checks clean. */
  private void repairAndAssertClean() {
    database.command("sql", "CHECK DATABASE FIX").close();
    try (final ResultSet result = database.command("sql", "CHECK DATABASE")) {
      final Result row = result.next();
      assertThat(((Number) row.getProperty("unreachableEdgeRecords")).longValue()).as("unreachable edges: %s", row.toJSON()).isZero();
      assertThat(row.<Collection<?>>getProperty("corruptedRecords")).as("corruptedRecords: %s", row.toJSON()).isEmpty();
      assertThat(((Number) row.getProperty("invalidLinks")).longValue()).as("invalidLinks: %s", row.toJSON()).isZero();
      assertThat(((Number) row.getProperty("missingReferenceBack")).longValue()).as("missingReferenceBack: %s", row.toJSON())
          .isZero();
    }
  }

  /** The slot of the database was handed back and the thread is free: a new batch builds, loads and closes. */
  private void assertAnotherBatchRuns() {
    final long edgesBefore = database.countType(LINK, true);
    try (final GraphBatch next = database.batch().build()) {
      final RID[] vertices = next.createVertices(NODE, 2);
      next.newEdge(vertices[0], LINK, vertices[1]);
    }
    assertThat(database.isTransactionActive()).isFalse();
    assertThat(database.countType(LINK, true)).isEqualTo(edgesBefore + 1);
  }

  private RID[] createVerticesOutsideTheBatch(final int count) {
    final RID[] rids = new RID[count];
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        rids[i] = database.newVertex(NODE).set("name", "e" + i).save().getIdentity();
    });
    return rids;
  }

  private static Object[][] namedVertices(final int count) {
    final Object[][] props = new Object[count][];
    for (int i = 0; i < count; i++)
      props[i] = new Object[] { "name", "e" + i };
    return props;
  }
}
