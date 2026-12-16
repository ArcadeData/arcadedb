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
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15443: the engine rebuilt an edge it copies (MOVE VERTEX, {@code Vertex.moveToBucket/moveToType},
 * {@code merge.relationship}, {@code refactor.cloneNodesWithRelationships}) by saving it WITHOUT its properties and then saving
 * it again with them. On an edge type with partitioned bucket selection the second save changes the partition key of a stored
 * record, which is refused, so the vertex could not be moved at all. The same two saves broke a MANDATORY edge property (the
 * first save has none), ran the update listeners and triggers on an edge that is being created, and wrote every index twice.
 * Each edge is now created once, with its properties. The key 50 maps to the third bucket of a 3-bucket type.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15443EdgeCreatedWithItsPropertiesTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE MV BUCKETS 3");
    database.command("sql", "CREATE EDGE TYPE ME BUCKETS 3");
    database.command("sql", "CREATE PROPERTY ME.k INTEGER");
    database.command("sql", "CREATE INDEX ON ME (k) UNIQUE");
    database.command("sql", "ALTER TYPE ME BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX MV SET name = 'a'");
      database.command("sql", "CREATE VERTEX MV SET name = 'b'");
    });
  }

  @Test
  void moveVertexToBucketKeepsItsOutgoingPartitionedEdge() {
    database.transaction(() -> database.command("sql",
        "CREATE EDGE ME FROM (SELECT FROM MV WHERE name = 'a') TO (SELECT FROM MV WHERE name = 'b') SET k = 50"));
    final String targetBucket = otherBucketThan(vertex("a"));

    database.transaction(() -> database.command("sql", "MOVE VERTEX (SELECT FROM MV WHERE name = 'a') TO BUCKET:" + targetBucket));

    assertThat(bucketOf(vertex("a").getIdentity())).isEqualTo(targetBucket);
    assertMovedEdge("a", "b");
  }

  @Test
  void moveVertexToBucketKeepsItsIncomingPartitionedEdge() {
    database.transaction(() -> database.command("sql",
        "CREATE EDGE ME FROM (SELECT FROM MV WHERE name = 'a') TO (SELECT FROM MV WHERE name = 'b') SET k = 50"));
    final String targetBucket = otherBucketThan(vertex("b"));

    database.transaction(() -> database.command("sql", "MOVE VERTEX (SELECT FROM MV WHERE name = 'b') TO BUCKET:" + targetBucket));

    assertThat(bucketOf(vertex("b").getIdentity())).isEqualTo(targetBucket);
    assertMovedEdge("a", "b");
  }

  @Test
  void moveToTypeKeepsAPartitionedSelfLoop() {
    database.command("sql", "CREATE VERTEX TYPE MV2");
    database.transaction(() -> database.command("sql",
        "CREATE EDGE ME FROM (SELECT FROM MV WHERE name = 'a') TO (SELECT FROM MV WHERE name = 'a') SET k = 50"));

    database.transaction(() -> vertex("a").moveToType("MV2"));

    final Vertex moved = database.query("sql", "SELECT FROM MV2 WHERE name = 'a'").next().getVertex().orElseThrow();
    final List<Edge> edges = edgesWithKey(50);
    assertThat(edges).hasSize(1);
    assertThat(edges.getFirst().getOut()).isEqualTo(moved.getIdentity());
    assertThat(edges.getFirst().getIn()).isEqualTo(moved.getIdentity());
    assertThat(bucketOf(edges.getFirst().getIdentity())).isEqualTo("ME_2");
  }

  /** Correlated: the first of the two saves had no property, so a MANDATORY one refused the move. */
  @Test
  void moveVertexKeepsAnEdgeWithAMandatoryProperty() {
    database.command("sql", "CREATE EDGE TYPE MANDATORY_E");
    database.command("sql", "CREATE PROPERTY MANDATORY_E.w INTEGER (mandatory true)");
    database.transaction(() -> database.command("sql",
        "CREATE EDGE MANDATORY_E FROM (SELECT FROM MV WHERE name = 'a') TO (SELECT FROM MV WHERE name = 'b') SET w = 7"));
    final String targetBucket = otherBucketThan(vertex("a"));

    database.transaction(() -> database.command("sql", "MOVE VERTEX (SELECT FROM MV WHERE name = 'a') TO BUCKET:" + targetBucket));

    final List<Edge> edges = toList(database.query("sql", "SELECT FROM MANDATORY_E"));
    assertThat(edges).hasSize(1);
    assertThat(edges.getFirst().getInteger("w")).isEqualTo(7);
    assertThat(edges.getFirst().getOut()).isEqualTo(vertex("a").getIdentity());
  }

  /** Correlated: the rebuilt edge is created, so the listeners and the triggers see a create and no update. */
  @Test
  void moveVertexCreatesTheEdgeWithItsPropertiesAndDoesNotUpdateIt() {
    database.transaction(() -> database.command("sql",
        "CREATE EDGE ME FROM (SELECT FROM MV WHERE name = 'a') TO (SELECT FROM MV WHERE name = 'b') SET k = 50"));
    final String targetBucket = otherBucketThan(vertex("a"));

    final AtomicInteger createdWithKey = new AtomicInteger();
    final AtomicInteger edgeUpdates = new AtomicInteger();
    final BeforeRecordCreateListener onCreate = record -> {
      if (record instanceof Edge edge && Integer.valueOf(50).equals(edge.get("k")))
        createdWithKey.incrementAndGet();
      return true;
    };
    final BeforeRecordUpdateListener onUpdate = record -> {
      if (record instanceof Edge)
        edgeUpdates.incrementAndGet();
      return true;
    };
    database.getEvents().registerListener(onCreate).registerListener(onUpdate);
    try {
      // BY ITS RID: A SCAN OF THE TYPE CAN MEET THE MOVED VERTEX AGAIN IN THE TARGET BUCKET AND MOVE IT A SECOND TIME (ISSUE #15537)
      final RID source = vertex("a").getIdentity();
      database.transaction(() -> database.command("sql", "MOVE VERTEX " + source + " TO BUCKET:" + targetBucket));
    } finally {
      database.getEvents().unregisterListener(onCreate).unregisterListener(onUpdate);
    }

    assertThat(createdWithKey.get()).isEqualTo(1);
    assertThat(edgeUpdates.get()).isZero();
    assertMovedEdge("a", "b");
  }

  @Test
  void mergeRelationshipCreatesAPartitionedEdgeWithItsKey() {
    database.transaction(() -> database.command("opencypher",
        "MATCH (a:MV {name: 'a'}), (b:MV {name: 'b'}) CALL merge.relationship(a, 'ME', {k: 50}, {}, b, {}) YIELD rel RETURN rel"));

    final List<Edge> edges = edgesWithKey(50);
    assertThat(edges).hasSize(1);
    assertThat(edges.getFirst().getOut()).isEqualTo(vertex("a").getIdentity());
    assertThat(bucketOf(edges.getFirst().getIdentity())).isEqualTo("ME_2");
  }

  @Test
  void mergeRelationshipCreatesAnEdgeWithAMandatoryProperty() {
    database.command("sql", "CREATE EDGE TYPE MANDATORY_E");
    database.command("sql", "CREATE PROPERTY MANDATORY_E.w INTEGER (mandatory true)");

    database.transaction(() -> database.command("opencypher",
        "MATCH (a:MV {name: 'a'}), (b:MV {name: 'b'}) CALL merge.relationship(a, 'MANDATORY_E', {w: 1}, {w: 7, x: 'c'}, b, {}) "
            + "YIELD rel RETURN rel"));

    final List<Edge> edges = toList(database.query("sql", "SELECT FROM MANDATORY_E"));
    assertThat(edges).hasSize(1);
    // createProps are applied after matchProps, as they were when the edge was updated after its creation
    assertThat(edges.getFirst().getInteger("w")).isEqualTo(7);
    assertThat(edges.getFirst().getString("x")).isEqualTo("c");
  }

  /**
   * A partitioned type cannot be cloned (its key is UNIQUE, a clone would duplicate it), so the clone is checked on the other refusal
   * the two saves raised: a MANDATORY property missing at the first one. The procedure logs and skips an edge it fails to copy.
   */
  @Test
  void cloneNodesWithRelationshipsCopiesAnEdgeWithAMandatoryProperty() {
    database.command("sql", "CREATE EDGE TYPE MANDATORY_E");
    database.command("sql", "CREATE PROPERTY MANDATORY_E.w INTEGER (mandatory true)");
    database.transaction(() -> database.command("sql",
        "CREATE EDGE MANDATORY_E FROM (SELECT FROM MV WHERE name = 'a') TO (SELECT FROM MV WHERE name = 'b') SET w = 7"));

    database.transaction(() -> database.command("opencypher",
        "MATCH (a:MV {name: 'a'}) CALL refactor.cloneNodesWithRelationships([a]) YIELD input, output RETURN output"));

    final List<Edge> edges = toList(database.query("sql", "SELECT FROM MANDATORY_E WHERE w = 7"));
    assertThat(edges).hasSize(2);
    assertThat(edges.stream().map(Edge::getIn).distinct()).containsExactly(vertex("b").getIdentity());
  }

  private void assertMovedEdge(final String from, final String to) {
    final List<Edge> edges = edgesWithKey(50);
    assertThat(edges).hasSize(1);
    final Edge edge = edges.getFirst();
    assertThat(edge.getOut()).isEqualTo(vertex(from).getIdentity());
    assertThat(edge.getIn()).isEqualTo(vertex(to).getIdentity());
    assertThat(bucketOf(edge.getIdentity())).isEqualTo("ME_2");
    assertThat(vertex(from).countEdges(Vertex.DIRECTION.OUT, "ME")).isEqualTo(1);
    assertThat(vertex(to).countEdges(Vertex.DIRECTION.IN, "ME")).isEqualTo(1);
  }

  private List<Edge> edgesWithKey(final int key) {
    return toList(database.query("sql", "SELECT FROM ME WHERE k = ?", key));
  }

  private static List<Edge> toList(final ResultSet resultSet) {
    return resultSet.stream().map(Result::getEdge).map(e -> e.orElseThrow()).toList();
  }

  private Vertex vertex(final String name) {
    return database.query("sql", "SELECT FROM MV WHERE name = ?", name).next().getVertex().orElseThrow();
  }

  private String bucketOf(final RID rid) {
    return database.getSchema().getBucketById(rid.getBucketId()).getName();
  }

  private String otherBucketThan(final Vertex vertex) {
    return bucketOf(vertex.getIdentity()).equals("MV_1") ? "MV_2" : "MV_1";
  }
}
