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
package com.arcadedb.graph.olap;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DefaultDataEncryption;
import com.arcadedb.database.RID;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.NeighborView;
import com.arcadedb.graph.NodeEdgeWeights;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import javax.crypto.SecretKey;
import java.io.File;
import java.io.RandomAccessFile;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the Graph OLAP module — CSR building, columnar storage, vectorized scan, and analytical operations.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GraphAnalyticalViewTest extends TestHelper {

  @Test
  void emptyGraph() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    assertThat(gav.getNodeCount()).isEqualTo(0);
    assertThat(gav.getEdgeCount()).isEqualTo(0);
    assertThat(gav.isBuilt()).isTrue();
    assertThat(gav.getEdgeTypes()).isEmpty();
  }

  @Test
  void notBuiltThrows() {
    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    assertThatThrownBy(() -> gav.getNodeCount()).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void simpleChain() {
    // A -> B -> C
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex c = database.newVertex("Person").set("name", "Charlie").save();
    a.newEdge("FOLLOWS", b);
    b.newEdge("FOLLOWS", c);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    assertThat(gav.getNodeCount()).isEqualTo(3);
    assertThat(gav.getEdgeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount("FOLLOWS")).isEqualTo(2);
    assertThat(gav.getEdgeTypes()).containsExactly("FOLLOWS");

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    final int idC = gav.getNodeId(c.getIdentity());

    assertThat(idA).isGreaterThanOrEqualTo(0);
    assertThat(idB).isGreaterThanOrEqualTo(0);
    assertThat(idC).isGreaterThanOrEqualTo(0);

    // Degrees
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(0);
    assertThat(gav.countEdges(idB, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.countEdges(idB, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.countEdges(idC, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(0);
    assertThat(gav.countEdges(idC, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(1);

    // Cross-type and BOTH
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT)).isEqualTo(1);
    assertThat(gav.countEdges(idC, Vertex.DIRECTION.IN)).isEqualTo(1);
    assertThat(gav.countEdges(idB, Vertex.DIRECTION.BOTH, "FOLLOWS")).isEqualTo(2);

    // Connectivity
    assertThat(gav.isConnectedTo(idA, idB, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(gav.isConnectedTo(idA, idC, Vertex.DIRECTION.OUT, "FOLLOWS")).isFalse();
    assertThat(gav.isConnectedTo(idB, idC, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(gav.isConnectedTo(idA, idB, Vertex.DIRECTION.OUT)).isTrue();
    assertThat(gav.isConnectedTo(idB, idA, Vertex.DIRECTION.IN)).isTrue();

    // Neighbor arrays
    assertThat(gav.getVertices(idA, Vertex.DIRECTION.OUT, "FOLLOWS")).containsExactly(idB);
    assertThat(gav.getVertices(idB, Vertex.DIRECTION.OUT, "FOLLOWS")).containsExactly(idC);
    assertThat(gav.getVertices(idC, Vertex.DIRECTION.OUT, "FOLLOWS")).isEmpty();
    assertThat(gav.getVertices(idA, Vertex.DIRECTION.OUT)).containsExactly(idB);
    assertThat(gav.getVertices(idC, Vertex.DIRECTION.IN)).containsExactly(idB);

    // Property access
    assertThat(gav.getProperty(idA, "name")).isEqualTo("Alice");
    assertThat(gav.getProperty(idB, "name")).isEqualTo("Bob");
    assertThat(gav.getProperty(idC, "name")).isEqualTo("Charlie");
  }

  @Test
  void starTopology() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex hub = database.newVertex("Person").set("name", "Hub").save();
    final List<RID> spokeRIDs = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      final MutableVertex spoke = database.newVertex("Person").set("name", "Spoke_" + i).save();
      hub.newEdge("FOLLOWS", spoke);
      spokeRIDs.add(spoke.getIdentity());
    }
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    assertThat(gav.getNodeCount()).isEqualTo(11);
    assertThat(gav.getEdgeCount()).isEqualTo(10);

    final int hubId = gav.getNodeId(hub.getIdentity());
    assertThat(gav.countEdges(hubId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(10);
    assertThat(gav.countEdges(hubId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(0);

    for (final RID spokeRID : spokeRIDs) {
      final int spokeId = gav.getNodeId(spokeRID);
      assertThat(gav.countEdges(spokeId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(0);
      assertThat(gav.countEdges(spokeId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(1);
      assertThat(gav.isConnectedTo(hubId, spokeId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    }
  }

  @Test
  void vectorizedScan() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    database.begin();
    final MutableVertex hub = database.newVertex("Node").set("id", 0).save();
    for (int i = 0; i < 100; i++) {
      final MutableVertex target = database.newVertex("Node").set("id", i + 1).save();
      hub.newEdge("LINK", target);
    }
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Node" }, new String[] { "LINK" });

    final int hubId = gav.getNodeId(hub.getIdentity());
    final CSRScanOperator scan = gav.scanNeighbors(hubId, Vertex.DIRECTION.OUT, "LINK");
    final DataVector batch = new DataVector(DataVector.Type.INT);

    int totalScanned = 0;
    while (scan.getNextBatch(batch))
      totalScanned += batch.getSize();

    assertThat(totalScanned).isEqualTo(100);
    assertThat(scan.totalNeighbors()).isEqualTo(100);
  }

  @Test
  void commonNeighbors() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    final MutableVertex c = database.newVertex("Person").set("name", "C").save();
    final MutableVertex d = database.newVertex("Person").set("name", "D").save();
    final MutableVertex e = database.newVertex("Person").set("name", "E").save();
    a.newEdge("KNOWS", c);
    a.newEdge("KNOWS", d);
    b.newEdge("KNOWS", c);
    b.newEdge("KNOWS", d);
    b.newEdge("KNOWS", e);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "KNOWS" });

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());

    assertThat(gav.countCommonNeighbors(idA, idB, Vertex.DIRECTION.OUT, "KNOWS")).isEqualTo(2);
    assertThat(gav.countCommonNeighbors(idA, idB, Vertex.DIRECTION.OUT)).isEqualTo(2);
  }

  @Test
  void multipleEdgeTypes() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("LIKES");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    final MutableVertex c = database.newVertex("Person").set("name", "C").save();
    a.newEdge("FOLLOWS", b);
    a.newEdge("LIKES", b);
    a.newEdge("FOLLOWS", c);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, null);

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    final int idC = gav.getNodeId(c.getIdentity());

    assertThat(gav.getEdgeTypes()).containsExactlyInAnyOrder("FOLLOWS", "LIKES");
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(2);
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "LIKES")).isEqualTo(1);
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT)).isEqualTo(3);
    assertThat(gav.countEdges(idB, Vertex.DIRECTION.IN)).isEqualTo(2);

    assertThat(gav.isConnectedTo(idA, idB, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(gav.isConnectedTo(idA, idB, Vertex.DIRECTION.OUT, "LIKES")).isTrue();
    assertThat(gav.isConnectedTo(idA, idC, Vertex.DIRECTION.OUT, "LIKES")).isFalse();

    assertThat(gav.getVertices(idA, Vertex.DIRECTION.OUT, "FOLLOWS")).containsExactlyInAnyOrder(idB, idC);
    assertThat(gav.getVertices(idA, Vertex.DIRECTION.OUT, "LIKES")).containsExactly(idB);

    final int[] allOut = gav.getVertices(idA, Vertex.DIRECTION.OUT);
    assertThat(allOut).hasSize(3);

    assertThat(gav.getEdgeCount("FOLLOWS")).isEqualTo(2);
    assertThat(gav.getEdgeCount("LIKES")).isEqualTo(1);
    assertThat(gav.getEdgeCount()).isEqualTo(3);
  }

  @Test
  void multipleVertexTypes() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createVertexType("Company");
    database.getSchema().createEdgeType("WORKS_AT");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex acme = database.newVertex("Company").set("name", "ACME").save();
    alice.newEdge("WORKS_AT", acme);
    bob.newEdge("WORKS_AT", acme);
    alice.newEdge("KNOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(null, null);

    assertThat(gav.getNodeCount()).isEqualTo(3);

    final int idAlice = gav.getNodeId(alice.getIdentity());
    final int idBob = gav.getNodeId(bob.getIdentity());
    final int idAcme = gav.getNodeId(acme.getIdentity());

    assertThat(gav.getNodeTypeName(idAlice)).isEqualTo("Person");
    assertThat(gav.getNodeTypeName(idAcme)).isEqualTo("Company");

    assertThat(gav.countEdges(idAlice, Vertex.DIRECTION.OUT, "WORKS_AT")).isEqualTo(1);
    assertThat(gav.countEdges(idAlice, Vertex.DIRECTION.OUT, "KNOWS")).isEqualTo(1);
    assertThat(gav.countEdges(idAlice, Vertex.DIRECTION.OUT)).isEqualTo(2);
    assertThat(gav.countEdges(idAcme, Vertex.DIRECTION.IN, "WORKS_AT")).isEqualTo(2);

    assertThat(gav.isConnectedTo(idAlice, idAcme, Vertex.DIRECTION.OUT, "WORKS_AT")).isTrue();
    assertThat(gav.isConnectedTo(idAlice, idBob, Vertex.DIRECTION.OUT, "KNOWS")).isTrue();

    assertThat(gav.countCommonNeighbors(idAlice, idBob, Vertex.DIRECTION.OUT, "WORKS_AT")).isEqualTo(1);

    assertThat(gav.getProperty(idAlice, "name")).isEqualTo("Alice");
    assertThat(gav.getProperty(idAcme, "name")).isEqualTo("ACME");
  }

  @Test
  void selectiveEdgeTypeBuild() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("LIKES");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    a.newEdge("FOLLOWS", b);
    a.newEdge("LIKES", b);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    final int idA = gav.getNodeId(a.getIdentity());
    assertThat(gav.getEdgeTypes()).containsExactly("FOLLOWS");
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "LIKES")).isEqualTo(0);
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT)).isEqualTo(1);
  }

  @Test
  void nonexistentEdgeTypeReturnsZero() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(null, null);

    final int idA = gav.getNodeId(a.getIdentity());
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "NONEXISTENT")).isEqualTo(0);
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.IN, "NONEXISTENT")).isEqualTo(0);
    assertThat(gav.getVertices(idA, Vertex.DIRECTION.OUT, "NONEXISTENT")).isEmpty();
    assertThat(gav.getVertices(idA, Vertex.DIRECTION.IN, "NONEXISTENT")).isEmpty();
    assertThat(gav.isConnectedTo(idA, 0, Vertex.DIRECTION.OUT, "NONEXISTENT")).isFalse();
    assertThat(gav.getEdgeCount("NONEXISTENT")).isEqualTo(0);
  }

  @Test
  void ridRoundTrip() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    a.newEdge("KNOWS", b);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "KNOWS" });

    final int idA = gav.getNodeId(a.getIdentity());
    final RID ridA = gav.getRID(idA);
    assertThat(ridA.getBucketId()).isEqualTo(a.getIdentity().getBucketId());
    assertThat(ridA.getPosition()).isEqualTo(a.getIdentity().getPosition());
  }

  @Test
  void nodeIdMappingPerBucket() {
    final NodeIdMapping mapping = new NodeIdMapping(4);

    // Register two buckets
    final int b0 = mapping.registerBucket(10, "Person", 4);
    final int b1 = mapping.registerBucket(20, "Company", 4);

    assertThat(b0).isEqualTo(0);
    assertThat(b1).isEqualTo(1);

    // Add nodes
    mapping.addNode(b0, 100L);
    mapping.addNode(b0, 200L);
    mapping.addNode(b0, 300L);
    mapping.addNode(b1, 50L);
    mapping.addNode(b1, 150L);

    mapping.compact();

    assertThat(mapping.size()).isEqualTo(5);
    assertThat(mapping.getNumBuckets()).isEqualTo(2);
    assertThat(mapping.getBucketSize(b0)).isEqualTo(3);
    assertThat(mapping.getBucketSize(b1)).isEqualTo(2);

    // Global IDs: bucket 0 gets [0,1,2], bucket 1 gets [3,4]
    assertThat(mapping.getBucketBase(b0)).isEqualTo(0);
    assertThat(mapping.getBucketBase(b1)).isEqualTo(3);

    // RID → globalId
    assertThat(mapping.getGlobalId(new RID(10, 100))).isEqualTo(0);
    assertThat(mapping.getGlobalId(new RID(10, 200))).isEqualTo(1);
    assertThat(mapping.getGlobalId(new RID(10, 300))).isEqualTo(2);
    assertThat(mapping.getGlobalId(new RID(20, 50))).isEqualTo(3);
    assertThat(mapping.getGlobalId(new RID(20, 150))).isEqualTo(4);
    assertThat(mapping.getGlobalId(new RID(99, 0))).isEqualTo(-1);

    // globalId → bucketIdx
    assertThat(mapping.getBucketIdx(0)).isEqualTo(b0);
    assertThat(mapping.getBucketIdx(2)).isEqualTo(b0);
    assertThat(mapping.getBucketIdx(3)).isEqualTo(b1);
    assertThat(mapping.getBucketIdx(4)).isEqualTo(b1);

    // globalId → localId
    assertThat(mapping.getLocalId(0)).isEqualTo(0);
    assertThat(mapping.getLocalId(2)).isEqualTo(2);
    assertThat(mapping.getLocalId(3)).isEqualTo(0);
    assertThat(mapping.getLocalId(4)).isEqualTo(1);

    // Type names
    assertThat(mapping.getTypeName(0)).isEqualTo("Person");
    assertThat(mapping.getTypeName(3)).isEqualTo("Company");
    assertThat(mapping.getBucketTypeName(b0)).isEqualTo("Person");
    assertThat(mapping.getBucketTypeName(b1)).isEqualTo("Company");
  }

  @Test
  void dataVector() {
    final DataVector vec = new DataVector(DataVector.Type.INT);
    assertThat(vec.getType()).isEqualTo(DataVector.Type.INT);
    assertThat(vec.getSize()).isEqualTo(0);

    vec.setInt(0, 42);
    vec.setInt(1, 99);
    vec.setSize(2);

    assertThat(vec.getInt(0)).isEqualTo(42);
    assertThat(vec.getInt(1)).isEqualTo(99);
    assertThat(vec.isNull(0)).isFalse();

    vec.setNull(2);
    assertThat(vec.isNull(2)).isTrue();

    vec.setFlat(true, 0);
    assertThat(vec.isFlat()).isTrue();
    assertThat(vec.getInt(0)).isEqualTo(42);
    assertThat(vec.getInt(1)).isEqualTo(42);
    assertThat(vec.getInt(999)).isEqualTo(42);

    vec.reset();
    assertThat(vec.getSize()).isEqualTo(0);
    assertThat(vec.isFlat()).isFalse();
  }

  @Test
  void memoryUsage() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    database.begin();
    final MutableVertex hub = database.newVertex("Node").save();
    for (int i = 0; i < 50; i++) {
      final MutableVertex target = database.newVertex("Node").save();
      hub.newEdge("LINK", target);
    }
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(null, null);

    assertThat(gav.getMemoryUsageBytes()).isGreaterThan(0);
    assertThat(gav.getBuildTimestamp()).isGreaterThan(0);
  }

  @Test
  void lightEdges() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    a.newLightEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.isConnectedTo(idA, idB, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
  }

  @Test
  void sortedNeighbors() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    database.begin();
    final MutableVertex hub = database.newVertex("Node").save();
    final List<MutableVertex> targets = new ArrayList<>();
    for (int i = 0; i < 20; i++)
      targets.add(database.newVertex("Node").save());
    for (int i = targets.size() - 1; i >= 0; i--)
      hub.newEdge("LINK", targets.get(i));
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(null, null);

    final int hubId = gav.getNodeId(hub.getIdentity());
    final int[] neighbors = gav.getVertices(hubId, Vertex.DIRECTION.OUT, "LINK");
    for (int i = 1; i < neighbors.length; i++)
      assertThat(neighbors[i]).isGreaterThanOrEqualTo(neighbors[i - 1]);
  }

  // --- Builder tests ---

  @Test
  void builderBasic() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").set("age", 30).save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").set("age", 25).save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    assertThat(gav.isBuilt()).isTrue();
    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    final int idA = gav.getNodeId(a.getIdentity());
    assertThat(gav.getProperty(idA, "name")).isEqualTo("Alice");
    assertThat(gav.getProperty(idA, "age")).isEqualTo(30);
  }

  @Test
  void builderPropertyFilter() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").set("age", 30).save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").set("age", 25).save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    // Only materialize "name", skip "age"
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name")
        .build();

    final int idA = gav.getNodeId(a.getIdentity());
    assertThat(gav.getProperty(idA, "name")).isEqualTo("Alice");
    assertThat(gav.getProperty(idA, "age")).isNull(); // not materialized
  }

  @Test
  void builderNoProperties() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    // Skip all properties
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties() // empty = no properties
        .build();

    final int idA = gav.getNodeId(a.getIdentity());
    assertThat(gav.getProperty(idA, "name")).isNull();
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
  }

  @Test
  void autoUpdate() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.isAutoUpdate()).isTrue();
    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    // Add a new vertex and edge
    database.begin();
    final MutableVertex c = database.newVertex("Person").set("name", "Charlie").save();
    b.newEdge("FOLLOWS", c);
    database.commit();

    // SYNCHRONOUS: overlay applied immediately after commit
    assertThat(gav.getNodeCount()).isEqualTo(3);
    assertThat(gav.getEdgeCount()).isEqualTo(2);

    final int idC = gav.getNodeId(c.getIdentity());
    assertThat(idC).isGreaterThanOrEqualTo(0);
    assertThat(gav.getProperty(idC, "name")).isEqualTo("Charlie");

    gav.drop();
  }

  // --- Status and async build tests ---

  @Test
  void statusLifecycle() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .buildAsync();

    // Initial status before build completes
    assertThat(gav.getStatus()).isIn(GraphAnalyticalView.Status.BUILDING, GraphAnalyticalView.Status.READY);

    // Wait for build to complete
    assertThat(gav.awaitReady(5, TimeUnit.SECONDS)).isTrue();
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.getNodeCount()).isEqualTo(0);

    gav.drop();
  }

  @Test
  void asyncBuildWithData() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .buildAsync();

    assertThat(gav.awaitReady(5, TimeUnit.SECONDS)).isTrue();
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    final int idA = gav.getNodeId(a.getIdentity());
    assertThat(gav.getProperty(idA, "name")).isEqualTo("Alice");

    gav.drop();
  }

  @Test
  void statusNotBuilt() {
    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.NOT_BUILT);
  }

  @Test
  void syncBuildSetsReady() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
  }

  @Test
  void asyncAutoUpdate() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .buildAsync();

    assertThat(gav.awaitReady(5, TimeUnit.SECONDS)).isTrue();
    assertThat(gav.getNodeCount()).isEqualTo(2);

    // Add more data — SYNCHRONOUS mode applies overlay immediately
    database.begin();
    final MutableVertex c = database.newVertex("Person").set("name", "Charlie").save();
    b.newEdge("FOLLOWS", c);
    database.commit();

    assertThat(gav.getNodeCount()).isEqualTo(3);

    gav.drop();
  }

  // --- Registry tests ---

  @Test
  void registryRegisterAndGet() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("social-graph")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    assertThat(GraphAnalyticalViewRegistry.get(database, "social-graph")).isSameAs(gav);
    assertThat(GraphAnalyticalViewRegistry.getAll(database)).hasSize(1);

    gav.drop();
    assertThat(GraphAnalyticalViewRegistry.get(database, "social-graph")).isNull();
  }

  @Test
  void registryMultipleViews() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("BLOCKS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    a.newEdge("FOLLOWS", b);
    a.newEdge("BLOCKS", b);
    database.commit();

    final GraphAnalyticalView follows = GraphAnalyticalView.builder(database)
        .withName("follows-view")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    final GraphAnalyticalView blocks = GraphAnalyticalView.builder(database)
        .withName("blocks-view")
        .withVertexTypes("Person")
        .withEdgeTypes("BLOCKS")
        .build();

    assertThat(GraphAnalyticalViewRegistry.getAll(database)).hasSize(2);
    assertThat(GraphAnalyticalViewRegistry.get(database, "follows-view")).isSameAs(follows);
    assertThat(GraphAnalyticalViewRegistry.get(database, "blocks-view")).isSameAs(blocks);
    assertThat(follows.getEdgeCount("FOLLOWS")).isEqualTo(1);
    assertThat(blocks.getEdgeCount("BLOCKS")).isEqualTo(1);

    follows.drop();
    blocks.drop();
  }

  @Test
  void gavName() {
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("test-view")
        .build();

    assertThat(gav.getName()).isEqualTo("test-view");
    gav.drop();
  }

  @Test
  void gavConfigAccessors() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("config-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name", "age")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getName()).isEqualTo("config-test");
    assertThat(gav.getVertexTypes()).containsExactly("Person");
    assertThat(gav.getEdgeTypeFilter()).containsExactly("FOLLOWS");
    assertThat(gav.getPropertyFilter()).containsExactly("name", "age");
    assertThat(gav.isAutoUpdate()).isTrue();

    gav.drop();
  }

  // --- Schema persistence tests ---

  @Test
  void persistenceRoundTrip() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.newVertex("Person").set("name", "Bob").save();
    database.commit();

    // Create a named GAV — should auto-save to schema
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("social-persist")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    // Verify it's persisted in schema extensions
    final JSONObject ext = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(ext).isNotNull();
    assertThat(ext.has("social-persist")).isTrue();

    final JSONObject gavDef = ext.getJSONObject("social-persist");
    assertThat(gavDef.getString("name")).isEqualTo("social-persist");
    assertThat(gavDef.getString("updateMode")).isEqualTo("SYNCHRONOUS");

    // Close removes from schema
    gav.drop();
    final JSONObject extAfter = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(extAfter).isNull();
  }

  @Test
  void restoreFromSchema() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final var alice = database.newVertex("Person").set("name", "Alice").save();
    final var bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    // Create a named GAV
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("restore-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(2);

    // Simulate "unload" — close without removing from schema
    GraphTraversalProviderRegistry.clearAll(database);
    GraphAnalyticalViewRegistry.unregister(database, "restore-test");

    // Restore from schema — should rebuild asynchronously
    final int restored = GraphAnalyticalViewPersistence.restoreAll(database);
    assertThat(restored).isEqualTo(1);

    // Wait for async rebuild
    final GraphAnalyticalView restoredGav = GraphAnalyticalViewRegistry.get(database, "restore-test");
    assertThat(restoredGav).isNotNull();
    assertThat(restoredGav.awaitReady(5, TimeUnit.SECONDS)).isTrue();
    assertThat(restoredGav.getNodeCount()).isEqualTo(2);
    assertThat(restoredGav.getEdgeCount()).isEqualTo(1);

    // Clean up both
    restoredGav.drop();
  }

  @Test
  void schemaExtensionGeneric() {
    // Test the generic extension mechanism
    assertThat(database.getSchema().getExtension("nonexistent")).isNull();

    final JSONObject testExt = new JSONObject();
    testExt.put("key", "value");
    database.getSchema().setExtension("testModule", testExt);

    final JSONObject loaded = database.getSchema().getExtension("testModule");
    assertThat(loaded).isNotNull();
    assertThat(loaded.getString("key")).isEqualTo("value");

    // Remove
    database.getSchema().setExtension("testModule", null);
    assertThat(database.getSchema().getExtension("testModule")).isNull();
  }

  // --- Traversal provider integration tests ---

  @Test
  void traversalProviderRegistration() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    // Clear any providers left by previous tests
    GraphTraversalProviderRegistry.clearAll(database);

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    // GAV should auto-register as a traversal provider
    assertThat(GraphTraversalProviderRegistry.getProviders(database)).hasSize(1);
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isSameAs(gav);

    // Provider should report correct coverage
    assertThat(gav.coversVertexType("Person")).isTrue();
    assertThat(gav.coversVertexType("Company")).isFalse();
    assertThat(gav.coversEdgeType("FOLLOWS")).isTrue();
    assertThat(gav.coversEdgeType("BLOCKS")).isFalse();

    gav.drop();
    assertThat(GraphTraversalProviderRegistry.getProviders(database)).isEmpty();
  }

  @Test
  void coversAllTypesWhenExplicitTypesMatchSchema() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    GraphTraversalProviderRegistry.clearAll(database);

    // GAV built with explicit types that cover ALL vertex/edge types in the schema
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    // coversVertexType(null) and coversEdgeType(null) should return true
    // because the explicit types cover everything in the schema
    assertThat(gav.coversVertexType(null)).isTrue();
    assertThat(gav.coversEdgeType(null)).isTrue();

    // findProvider with null edge types should also find the GAV
    assertThat(GraphTraversalProviderRegistry.findProvider(database)).isSameAs(gav);

    gav.drop();
  }

  @Test
  void doesNotCoverAllTypesWhenSchemaHasMore() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createVertexType("Company");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("WORKS_AT");
    // an unlisted type counts against the view only once it holds a vertex a walk could reach
    database.transaction(() -> database.newVertex("Company").save());

    GraphTraversalProviderRegistry.clearAll(database);

    // GAV built with only a subset of types
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    // coversVertexType(null) should be false — Company is not covered and holds a vertex
    assertThat(gav.coversVertexType(null)).isFalse();
    // coversEdgeType(null) should be false — WORKS_AT is not covered
    assertThat(gav.coversEdgeType(null)).isFalse();

    // findProvider with null should NOT find this GAV
    assertThat(GraphTraversalProviderRegistry.findProvider(database)).isNull();

    // Company is not covered, so a walk over FOLLOWS could leave the view: only a caller that handles it may have it (#9301)
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNull();
    assertThat(GraphTraversalProviderRegistry.findProviderAllowingPartialVertexCoverage(database, "FOLLOWS")).isSameAs(gav);

    gav.drop();
  }

  @Test
  void traversalProviderAllTypes() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    // GAV with no type filters (covers all types)
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database).build();

    assertThat(gav.coversVertexType(null)).isTrue();
    assertThat(gav.coversVertexType("Person")).isTrue();
    assertThat(gav.coversVertexType("Anything")).isTrue();
    assertThat(gav.coversEdgeType(null)).isTrue();
    assertThat(gav.coversEdgeType("FOLLOWS")).isTrue();

    gav.drop();
  }

  @Test
  void cypherQueryWithGAV() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    bob.newEdge("KNOWS", charlie);
    database.commit();

    // Build GAV covering KNOWS edges
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("social")
        .withEdgeTypes("KNOWS")
        .build();

    // Run a Cypher query — the optimizer should use GAVExpandAll when edge variable is not captured
    final ResultSet rs = database.command("cypher",
        "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS source, b.name AS target ORDER BY source, target");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("source") + "->" + r.getProperty("target"));
    }
    rs.close();

    assertThat(results).containsExactly("Alice->Bob", "Bob->Charlie");

    gav.drop();
  }

  @Test
  void cypherQueryWithEdgeVariable() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("KNOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("social2")
        .withEdgeTypes("KNOWS")
        .build();

    // When edge variable is captured [r:KNOWS], GAV can't be used (no edge objects in CSR)
    // Query should still work correctly via standard OLTP path
    final ResultSet rs = database.command("cypher",
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.name AS source, b.name AS target");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("source") + "->" + r.getProperty("target"));
    }
    rs.close();

    assertThat(results).containsExactly("Alice->Bob");

    gav.drop();
  }

  @Test
  void cypherTraditionalPathUsesGAV() {
    // Queries with aggregation disable the optimizer, falling back to the traditional path.
    // The traditional path's MatchRelationshipStep should still use GAV for fast neighbor lookup.
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    alice.newEdge("KNOWS", charlie);
    bob.newEdge("KNOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("socialAgg")
        .withEdgeTypes("KNOWS")
        .build();

    // This query has aggregation (collect) which disables the optimizer,
    // but GAV should still be used in the traditional path via MatchRelationshipStep
    final ResultSet rs = database.command("cypher",
        "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, collect(b.name) AS friends ORDER BY person");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      final List<String> friends = r.getProperty("friends");
      final List<String> sorted = new ArrayList<>(friends);
      Collections.sort(sorted);
      results.add(r.getProperty("person") + "->" + sorted);
    }
    rs.close();

    assertThat(results).containsExactly("Alice->[Bob, Charlie]", "Bob->[Charlie]");

    gav.drop();
  }

  @Test
  void cypherTraditionalPathWithWhereAndGAV() {
    // Test GAV usage in traditional path with WHERE clause and property constraints
    database.getSchema().createVertexType("Session");
    database.getSchema().createVertexType("Resource");
    database.getSchema().createEdgeType("ACCESSED");

    database.begin();
    final MutableVertex s1 = database.newVertex("Session").set("sessionId", "s1").set("duration", 500).save();
    final MutableVertex s2 = database.newVertex("Session").set("sessionId", "s2").set("duration", 100).save();
    final MutableVertex r1 = database.newVertex("Resource").set("name", "file1").save();
    final MutableVertex r2 = database.newVertex("Resource").set("name", "file2").save();
    s1.newEdge("ACCESSED", r1);
    s1.newEdge("ACCESSED", r2);
    s2.newEdge("ACCESSED", r1);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("sessionGraph")
        .withEdgeTypes("ACCESSED")
        .build();

    // Query similar to user's real use case: property constraint + aggregation
    final ResultSet rs = database.command("cypher",
        """
        MATCH (s:Session)-[:ACCESSED]->(r:Resource) WHERE s.duration > 300 \
        RETURN s.sessionId AS sid, collect(r.name) AS resources ORDER BY sid""");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      final List<String> resources = r.getProperty("resources");
      final List<String> sorted = new ArrayList<>(resources);
      Collections.sort(sorted);
      results.add(r.getProperty("sid") + "->" + sorted);
    }
    rs.close();

    // Only s1 (duration=500 > 300) should appear, with both resources
    assertThat(results).containsExactly("s1->[file1, file2]");

    gav.drop();
  }

  @Test
  void cypherGAVPreservesNodeInequalityBetweenChainVariables() {
    database.getSchema().createVertexType("Hub");
    database.getSchema().createVertexType("Leaf");
    database.getSchema().createEdgeType("LINKS");
    database.getSchema().createEdgeType("BOND");

    database.begin();
    final MutableVertex h1 = database.newVertex("Hub").set("k", "h1").save();
    final MutableVertex h2 = database.newVertex("Hub").set("k", "h2").save();
    final MutableVertex l1 = database.newVertex("Leaf").set("k", "l1").save();
    final MutableVertex l2 = database.newVertex("Leaf").set("k", "l2").save();
    final MutableVertex l3 = database.newVertex("Leaf").set("k", "l3").save();

    h1.newEdge("LINKS", l1).save();
    h1.newEdge("LINKS", l2).save();
    h2.newEdge("LINKS", l1).save();
    l1.newEdge("LINKS", h2).save();
    l3.newEdge("LINKS", h1).save();

    l1.newEdge("BOND", h1).save();
    l2.newEdge("BOND", h2).save();
    h2.newEdge("BOND", l3).save();
    database.commit();

    final String query =
        "MATCH (a:Hub)-[:LINKS]->(b)-[:BOND]->(c) WHERE a <> c " +
            "RETURN a.k AS x, c.k AS y ORDER BY x, y";

    final List<String> baseline = new ArrayList<>();
    try (ResultSet resultSet = database.command("cypher", query)) {
      while (resultSet.hasNext()) {
        final var result = resultSet.next();
        baseline.add(result.getProperty("x") + "->" + result.getProperty("y"));
      }
    }
    assertThat(baseline).containsExactly("h1->h2", "h2->h1");

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("nodeInequality")
        .withVertexTypes("Hub", "Leaf")
        .withEdgeTypes("LINKS", "BOND")
        .build();

    final List<String> accelerated = new ArrayList<>();
    try (ResultSet resultSet = database.command("cypher", "PROFILE " + query)) {
      while (resultSet.hasNext()) {
        final var result = resultSet.next();
        accelerated.add(result.getProperty("x") + "->" + result.getProperty("y"));
      }
      assertThat(resultSet.getExecutionPlan()).isPresent();
      assertThat(resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("provider=nodeInequality");
    }
    assertThat(accelerated).containsExactlyElementsOf(baseline);

    gav.drop();
  }

  // --- Columnar storage tests ---

  @Test
  void columnStoreBasics() {
    final ColumnStore store = new ColumnStore(5);

    final Column intCol = store.createColumn("age", Column.Type.INT);
    final Column strCol = store.createColumn("name", Column.Type.STRING);
    final Column dblCol = store.createColumn("score", Column.Type.DOUBLE);

    assertThat(store.getColumnCount()).isEqualTo(3);
    assertThat(store.getPropertyNames()).containsExactlyInAnyOrder("age", "name", "score");

    assertThat(intCol.isNull(0)).isTrue();
    assertThat(intCol.countNonNull()).isEqualTo(0);

    intCol.setInt(0, 30);
    intCol.setInt(2, 25);
    strCol.setString(0, "Alice");
    strCol.setString(1, "Bob");
    strCol.setString(2, "Alice");
    dblCol.setDouble(0, 9.5);

    assertThat(intCol.getInt(0)).isEqualTo(30);
    assertThat(intCol.isNull(0)).isFalse();
    assertThat(intCol.isNull(1)).isTrue();
    assertThat(intCol.countNonNull()).isEqualTo(2);

    assertThat(strCol.getString(0)).isEqualTo("Alice");
    assertThat(strCol.getString(1)).isEqualTo("Bob");
    assertThat(strCol.getString(2)).isEqualTo("Alice");

    assertThat(store.getValue(0, "age")).isEqualTo(30);
    assertThat(store.getValue(0, "name")).isEqualTo("Alice");
    assertThat(store.getValue(1, "age")).isNull();
    assertThat(store.getValue(0, "nonexistent")).isNull();
  }

  @Test
  void dictionaryEncoding() {
    final DictionaryEncoding dict = new DictionaryEncoding();
    assertThat(dict.size()).isEqualTo(0);

    final int codeA = dict.encode("Alice");
    final int codeB = dict.encode("Bob");
    final int codeA2 = dict.encode("Alice");

    assertThat(codeA).isEqualTo(0);
    assertThat(codeB).isEqualTo(1);
    assertThat(codeA2).isEqualTo(0);

    assertThat(dict.size()).isEqualTo(2);
    assertThat(dict.decode(0)).isEqualTo("Alice");
    assertThat(dict.decode(1)).isEqualTo("Bob");
    assertThat(dict.getCode("Unknown")).isEqualTo(-1);
  }

  @Test
  void columnScanOperatorFullScan() {
    final Column col = new Column("age", Column.Type.INT, 5);
    col.setInt(0, 30);
    col.setInt(1, 25);
    col.setInt(3, 40);
    col.setInt(4, 35);

    final ColumnScanOperator scan = new ColumnScanOperator(col);
    final DataVector batch = new DataVector(DataVector.Type.INT);

    assertThat(scan.getNextBatch(batch)).isTrue();
    assertThat(batch.getSize()).isEqualTo(5);
    assertThat(batch.getIntData()[0]).isEqualTo(30);
    assertThat(batch.isNull(0)).isFalse();
    assertThat(batch.isNull(2)).isTrue();

    assertThat(scan.getNextBatch(batch)).isFalse();

    scan.reset();
    assertThat(scan.getNextBatch(batch)).isTrue();
  }

  @Test
  void columnScanOperatorSelective() {
    final Column col = new Column("score", Column.Type.DOUBLE, 10);
    for (int i = 0; i < 10; i++)
      col.setDouble(i, i * 1.5);

    final int[] selection = { 2, 5, 7 };
    final ColumnScanOperator scan = new ColumnScanOperator(col, selection);
    final DataVector batch = new DataVector(DataVector.Type.DOUBLE);

    assertThat(scan.getNextBatch(batch)).isTrue();
    assertThat(batch.getSize()).isEqualTo(3);
    assertThat(batch.getDoubleData()[0]).isEqualTo(3.0);
    assertThat(batch.getDoubleData()[1]).isEqualTo(7.5);
    assertThat(batch.getDoubleData()[2]).isEqualTo(10.5);

    assertThat(scan.getNextBatch(batch)).isFalse();
  }

  @Test
  void columnarPropertyIntegration() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").set("age", 30).save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").set("age", 25).save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    bob.newEdge("KNOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(null, null);

    final int idAlice = gav.getNodeId(alice.getIdentity());
    final int idBob = gav.getNodeId(bob.getIdentity());
    final int idCharlie = gav.getNodeId(charlie.getIdentity());

    assertThat(gav.getProperty(idAlice, "name")).isEqualTo("Alice");
    assertThat(gav.getProperty(idBob, "name")).isEqualTo("Bob");
    assertThat(gav.getProperty(idCharlie, "name")).isEqualTo("Charlie");

    assertThat(gav.getProperty(idAlice, "age")).isEqualTo(30);
    assertThat(gav.getProperty(idBob, "age")).isEqualTo(25);
    assertThat(gav.getProperty(idCharlie, "age")).isNull();
  }

  @Test
  void columnarMultipleTypes() {
    database.getSchema().createVertexType("Item");
    database.getSchema().createEdgeType("RELATED");

    database.begin();
    final MutableVertex v1 = database.newVertex("Item")
        .set("name", "Widget").set("price", 19.99).set("quantity", 100).set("sku", 12345L).save();
    final MutableVertex v2 = database.newVertex("Item")
        .set("name", "Gadget").set("price", 29.99).set("quantity", 50).set("sku", 67890L).save();
    v1.newEdge("RELATED", v2);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(null, null);

    final int id1 = gav.getNodeId(v1.getIdentity());
    final int id2 = gav.getNodeId(v2.getIdentity());

    assertThat(gav.getProperty(id1, "name")).isEqualTo("Widget");
    assertThat(gav.getProperty(id1, "price")).isEqualTo(19.99);
    assertThat(gav.getProperty(id1, "quantity")).isEqualTo(100);
    assertThat(gav.getProperty(id1, "sku")).isEqualTo(12345L);

    assertThat(gav.getProperty(id2, "name")).isEqualTo("Gadget");
    assertThat(gav.getProperty(id2, "price")).isEqualTo(29.99);
  }

  @Test
  void nullBitset() {
    final Column col = new Column("val", Column.Type.INT, 128);

    for (int i = 0; i < 128; i++)
      assertThat(col.isNull(i)).isTrue();
    assertThat(col.countNonNull()).isEqualTo(0);

    for (int i = 0; i < 128; i += 2)
      col.setInt(i, i);

    assertThat(col.countNonNull()).isEqualTo(64);
    assertThat(col.isNull(0)).isFalse();
    assertThat(col.isNull(1)).isTrue();

    col.setNull(0);
    assertThat(col.isNull(0)).isTrue();
    assertThat(col.countNonNull()).isEqualTo(63);
  }

  // --- SQL integration tests (Phase 6) ---

  @Test
  void sqlOutWithGAV() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    alice.newEdge("KNOWS", charlie);
    bob.newEdge("KNOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("sql-out-test")
        .withEdgeTypes("KNOWS")
        .build();

    // SQL out() should be accelerated by GAV
    final ResultSet rs = database.query("sql", "SELECT name, out('KNOWS').size() AS friends FROM Person ORDER BY name");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("name") + ":" + r.getProperty("friends"));
    }
    rs.close();

    assertThat(results).containsExactly("Alice:2", "Bob:1", "Charlie:0");

    // Verify CSR acceleration is visible in PROFILE output
    final ResultSet profileRs = database.command("sql",
        "PROFILE SELECT name, out('KNOWS').size() AS friends FROM Person ORDER BY name");
    assertThat(profileRs.getExecutionPlan().isPresent()).isTrue();
    final String prettyPrint = profileRs.getExecutionPlan().get().prettyPrint(0, 2);
    assertThat(prettyPrint).contains("CSR-accelerated");
    profileRs.close();

    gav.drop();
  }

  @Test
  void sqlInWithGAV() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    alice.newEdge("KNOWS", charlie);
    bob.newEdge("KNOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("sql-in-test")
        .withEdgeTypes("KNOWS")
        .build();

    // SQL in() should be accelerated by GAV
    final ResultSet rs = database.query("sql", "SELECT name, in('KNOWS').size() AS inbound FROM Person ORDER BY name");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("name") + ":" + r.getProperty("inbound"));
    }
    rs.close();

    assertThat(results).containsExactly("Alice:0", "Bob:1", "Charlie:2");

    gav.drop();
  }

  @Test
  void sqlBothWithGAV() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    bob.newEdge("KNOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("sql-both-test")
        .withEdgeTypes("KNOWS")
        .build();

    // SQL both() should return neighbors in both directions
    final ResultSet rs = database.query("sql", "SELECT name, both('KNOWS').size() AS neighbors FROM Person ORDER BY name");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("name") + ":" + r.getProperty("neighbors"));
    }
    rs.close();

    // Alice->Bob, Bob->Charlie: Alice has 1 (Bob), Bob has 2 (Alice+Charlie), Charlie has 1 (Bob)
    assertThat(results).containsExactly("Alice:1", "Bob:2", "Charlie:1");

    gav.drop();
  }

  @Test
  void sqlOutWithEdgeTypeFilter() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");
    database.getSchema().createEdgeType("WORKS_WITH");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    alice.newEdge("WORKS_WITH", charlie);
    database.commit();

    // GAV covers only KNOWS
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("sql-filter-test")
        .withEdgeTypes("KNOWS")
        .build();

    // Query for KNOWS — should use GAV
    ResultSet rs = database.query("sql", "SELECT name, out('KNOWS').size() AS cnt FROM Person WHERE name = 'Alice'");
    assertThat(rs.hasNext()).isTrue();
    assertThat((int) rs.next().getProperty("cnt")).isEqualTo(1);
    rs.close();

    // Query for WORKS_WITH — GAV doesn't cover this, falls back to OLTP
    rs = database.query("sql", "SELECT name, out('WORKS_WITH').size() AS cnt FROM Person WHERE name = 'Alice'");
    assertThat(rs.hasNext()).isTrue();
    assertThat((int) rs.next().getProperty("cnt")).isEqualTo(1);
    rs.close();

    gav.drop();
  }

  @Test
  void sqlOutENotAccelerated() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("KNOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("sql-oute-test")
        .withEdgeTypes("KNOWS")
        .build();

    // outE() returns edges, which CSR doesn't store — should still work via OLTP path
    final ResultSet rs = database.query("sql", "SELECT outE('KNOWS').size() AS cnt FROM Person WHERE name = 'Alice'");
    assertThat(rs.hasNext()).isTrue();
    assertThat((int) rs.next().getProperty("cnt")).isEqualTo(1);
    rs.close();

    gav.drop();
  }

  @Test
  void sqlTraversalWithoutGAV() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("KNOWS", bob);
    database.commit();

    // No GAV built — standard OLTP path should work fine
    final ResultSet rs = database.query("sql", "SELECT name, out('KNOWS').size() AS cnt FROM Person ORDER BY name");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("name") + ":" + r.getProperty("cnt"));
    }
    rs.close();

    assertThat(results).containsExactly("Alice:1", "Bob:0");
  }

  // --- Algorithm CSR acceleration tests ---

  @Test
  void pageRankWithGAV() {
    database.getSchema().createVertexType("Page");
    database.getSchema().createEdgeType("LINKS");

    database.begin();
    final MutableVertex a = database.newVertex("Page").set("name", "A").save();
    final MutableVertex b = database.newVertex("Page").set("name", "B").save();
    final MutableVertex c = database.newVertex("Page").set("name", "C").save();
    a.newEdge("LINKS", b);
    a.newEdge("LINKS", c);
    b.newEdge("LINKS", c);
    c.newEdge("LINKS", a);
    database.commit();

    // Build GAV covering all types (no filter) — algorithms should use CSR path
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("pagerank-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.pagerank() YIELD node, score RETURN node.name AS name, score ORDER BY score DESC");

    final List<String> names = new ArrayList<>();
    double totalScore = 0;
    while (rs.hasNext()) {
      final var r = rs.next();
      names.add((String) r.getProperty("name"));
      totalScore += ((Number) r.getProperty("score")).doubleValue();
    }
    rs.close();

    assertThat(names).hasSize(3);
    // C has most incoming links (from A and B), should rank highest
    assertThat(names.getFirst()).isEqualTo("C");
    // Scores should sum to ~1.0
    assertThat(totalScore).isBetween(0.9, 1.1);

    // Verify CSR acceleration is visible in PROFILE output
    final ResultSet profileRs = database.command("opencypher",
        "PROFILE CALL algo.pagerank() YIELD node, score RETURN node.name AS name, score");
    assertThat(profileRs.getExecutionPlan().isPresent()).isTrue();
    final String prettyPrint = profileRs.getExecutionPlan().get().prettyPrint(0, 2);
    assertThat(prettyPrint).contains("CSR-accelerated");
    profileRs.close();

    gav.drop();
  }

  @Test
  void articleRankWithGAV() {
    database.getSchema().createVertexType("Page");
    database.getSchema().createEdgeType("LINKS");

    database.begin();
    final MutableVertex a = database.newVertex("Page").set("name", "A").save();
    final MutableVertex b = database.newVertex("Page").set("name", "B").save();
    final MutableVertex c = database.newVertex("Page").set("name", "C").save();
    a.newEdge("LINKS", b);
    a.newEdge("LINKS", c);
    b.newEdge("LINKS", c);
    c.newEdge("LINKS", a);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("articlerank-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.articlerank() YIELD node, score RETURN node.name AS name, score ORDER BY score DESC");

    final List<String> names = new ArrayList<>();
    while (rs.hasNext())
      names.add((String) rs.next().getProperty("name"));
    rs.close();

    assertThat(names).hasSize(3);
    // C has most incoming links, should rank highest (same topology as PageRank)
    assertThat(names.getFirst()).isEqualTo("C");

    gav.drop();
  }

  @Test
  void personalizedPageRankWithGAV() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    bob.newEdge("KNOWS", charlie);
    charlie.newEdge("KNOWS", alice);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("ppr-test")
        .build();

    // PPR from Alice: Alice should have highest score (source node)
    final ResultSet rs = database.query("opencypher",
        "MATCH (s:Person {name:'Alice'}) CALL algo.personalizedPageRank(s) YIELD nodeId, score RETURN nodeId, score ORDER BY score DESC");

    final List<Double> scores = new ArrayList<>();
    while (rs.hasNext())
      scores.add(((Number) rs.next().getProperty("score")).doubleValue());
    rs.close();

    assertThat(scores).hasSize(3);
    // Source node should have highest PPR score
    assertThat(scores.getFirst()).isGreaterThan(scores.get(1));

    gav.drop();
  }

  @Test
  void pageRankWithPartialGAVFallsBackToOLTP() {
    database.getSchema().createVertexType("Page");
    database.getSchema().createEdgeType("LINKS");
    database.getSchema().createEdgeType("CITES");

    database.begin();
    final MutableVertex a = database.newVertex("Page").set("name", "A").save();
    final MutableVertex b = database.newVertex("Page").set("name", "B").save();
    a.newEdge("LINKS", b);
    a.newEdge("CITES", b);
    database.commit();

    // GAV only covers LINKS, not all types — algorithms should fall back to OLTP
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("partial-test")
        .withEdgeTypes("LINKS")
        .build();

    // Should still produce correct results via OLTP path
    final ResultSet rs = database.query("opencypher",
        "CALL algo.pagerank() YIELD node, score RETURN node.name AS name, score");

    int count = 0;
    while (rs.hasNext()) {
      rs.next();
      count++;
    }
    rs.close();

    assertThat(count).isEqualTo(2);

    gav.drop();
  }

  // --- SQL shortestPath CSR acceleration ---

  @Test
  void sqlShortestPathWithGAV() {
    database.getSchema().createVertexType("City");
    database.getSchema().createEdgeType("ROAD");

    // Chain: A → B → C → D
    database.begin();
    final MutableVertex a = database.newVertex("City").set("name", "A").save();
    final MutableVertex b = database.newVertex("City").set("name", "B").save();
    final MutableVertex c = database.newVertex("City").set("name", "C").save();
    final MutableVertex d = database.newVertex("City").set("name", "D").save();
    a.newEdge("ROAD", b);
    b.newEdge("ROAD", c);
    c.newEdge("ROAD", d);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("shortest-path-test")
        .build();

    // shortestPath should find path A → B → C → D (length 4 vertices including endpoints)
    final ResultSet rs = database.query("sql",
        "SELECT shortestPath(" + a.getIdentity() + ", " + d.getIdentity() + ", 'OUT', 'ROAD') AS path");

    assertThat(rs.hasNext()).isTrue();
    final List<?> path = rs.next().getProperty("path");
    rs.close();

    assertThat(path).hasSize(4); // A, B, C, D
    assertThat(path.get(0)).isEqualTo(a.getIdentity());
    assertThat(path.get(3)).isEqualTo(d.getIdentity());

    // Verify CSR acceleration is visible in PROFILE output
    final ResultSet profileRs = database.command("sql",
        "PROFILE SELECT shortestPath(" + a.getIdentity() + ", " + d.getIdentity() + ", 'OUT', 'ROAD') AS path");
    assertThat(profileRs.hasNext()).isTrue();
    assertThat(profileRs.getExecutionPlan().isPresent()).isTrue();
    final String prettyPrint = profileRs.getExecutionPlan().get().prettyPrint(0, 2);
    assertThat(prettyPrint).contains("CSR-accelerated");
    profileRs.close();

    gav.drop();
  }

  // --- Algorithm CSR acceleration tests (additional algorithms) ---

  @Test
  void betweennessCentralityWithGAV() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    // Star topology with bidirectional edges: center has highest betweenness
    database.begin();
    final MutableVertex center = database.newVertex("Node").set("name", "Center").save();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    center.newEdge("LINK", a); a.newEdge("LINK", center);
    center.newEdge("LINK", b); b.newEdge("LINK", center);
    center.newEdge("LINK", c); c.newEdge("LINK", center);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("betweenness-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.betweenness() YIELD node, score RETURN node, score ORDER BY score DESC");

    final List<Double> scores = new ArrayList<>();
    while (rs.hasNext())
      scores.add(((Number) rs.next().getProperty("score")).doubleValue());
    rs.close();

    assertThat(scores).hasSize(4);
    // Center node should have highest betweenness (it mediates all paths)
    assertThat(scores.getFirst()).isGreaterThan(scores.get(1));

    gav.drop();
  }

  @Test
  void wccWithGAV() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    // Two disconnected components: {A,B} and {C,D}
    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    final MutableVertex d = database.newVertex("Node").set("name", "D").save();
    a.newEdge("LINK", b);
    c.newEdge("LINK", d);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("wcc-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.wcc() YIELD node, componentId RETURN node, componentId");

    final List<Integer> componentIds = new ArrayList<>();
    while (rs.hasNext())
      componentIds.add(((Number) rs.next().getProperty("componentId")).intValue());
    rs.close();

    assertThat(componentIds).hasSize(4);
    // Should have exactly 2 distinct components
    assertThat(componentIds.stream().distinct().count()).isEqualTo(2);

    gav.drop();
  }

  @Test
  void triangleCountWithGAV() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    // Triangle: A-B-C-A
    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    a.newEdge("LINK", b);
    b.newEdge("LINK", c);
    c.newEdge("LINK", a);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("triangle-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.triangleCount() YIELD node, triangles RETURN node, triangles");

    int totalTriangles = 0;
    int nodeCount = 0;
    while (rs.hasNext()) {
      totalTriangles += ((Number) rs.next().getProperty("triangles")).intValue();
      nodeCount++;
    }
    rs.close();

    assertThat(nodeCount).isEqualTo(3);
    // Each node participates in 1 triangle, sum = 3, total unique = 3/3 = 1
    assertThat(totalTriangles).isEqualTo(3);

    gav.drop();
  }

  @Test
  void louvainWithGAV() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    // Two dense clusters with weak bridge
    database.begin();
    final MutableVertex a1 = database.newVertex("Node").set("name", "A1").save();
    final MutableVertex a2 = database.newVertex("Node").set("name", "A2").save();
    final MutableVertex a3 = database.newVertex("Node").set("name", "A3").save();
    final MutableVertex b1 = database.newVertex("Node").set("name", "B1").save();
    final MutableVertex b2 = database.newVertex("Node").set("name", "B2").save();
    final MutableVertex b3 = database.newVertex("Node").set("name", "B3").save();
    // Cluster A: fully connected
    a1.newEdge("LINK", a2); a2.newEdge("LINK", a1);
    a1.newEdge("LINK", a3); a3.newEdge("LINK", a1);
    a2.newEdge("LINK", a3); a3.newEdge("LINK", a2);
    // Cluster B: fully connected
    b1.newEdge("LINK", b2); b2.newEdge("LINK", b1);
    b1.newEdge("LINK", b3); b3.newEdge("LINK", b1);
    b2.newEdge("LINK", b3); b3.newEdge("LINK", b2);
    // Bridge
    a3.newEdge("LINK", b1); b1.newEdge("LINK", a3);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("louvain-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.louvain() YIELD node, communityId, modularity RETURN node, communityId");

    final List<Integer> communities = new ArrayList<>();
    while (rs.hasNext())
      communities.add(((Number) rs.next().getProperty("communityId")).intValue());
    rs.close();

    assertThat(communities).hasSize(6);
    // Should detect at least 2 communities
    assertThat(communities.stream().distinct().count()).isGreaterThanOrEqualTo(2);

    gav.drop();
  }

  @Test
  void bfsWithGAV() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    a.newEdge("LINK", b);
    b.newEdge("LINK", c);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("bfs-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "MATCH (s:Node {name:'A'}) CALL algo.bfs(s) YIELD node, depth RETURN node, depth ORDER BY depth");

    final List<Integer> depths = new ArrayList<>();
    while (rs.hasNext())
      depths.add(((Number) rs.next().getProperty("depth")).intValue());
    rs.close();

    // BFS does not include the start node itself, so depths start at 1
    assertThat(depths).containsExactly(1, 2);

    gav.drop();
  }

  @Test
  void sccWithGAV() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    // Cycle A→B→C→A forms one SCC, D is separate
    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    final MutableVertex d = database.newVertex("Node").set("name", "D").save();
    a.newEdge("LINK", b);
    b.newEdge("LINK", c);
    c.newEdge("LINK", a);
    a.newEdge("LINK", d);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("scc-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.scc() YIELD node, componentId RETURN node, componentId");

    final List<Integer> components = new ArrayList<>();
    while (rs.hasNext())
      components.add(((Number) rs.next().getProperty("componentId")).intValue());
    rs.close();

    assertThat(components).hasSize(4);
    // Should have 2 SCCs: {A,B,C} and {D}
    assertThat(components.stream().distinct().count()).isEqualTo(2);

    gav.drop();
  }

  @Test
  void eigenvectorCentralityWithGAV() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    a.newEdge("LINK", b); b.newEdge("LINK", a);
    a.newEdge("LINK", c); c.newEdge("LINK", a);
    b.newEdge("LINK", c); c.newEdge("LINK", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("eigenvector-test")
        .build();

    final ResultSet rs = database.query("opencypher",
        "CALL algo.eigenvector() YIELD node, score RETURN node, score");

    int count = 0;
    while (rs.hasNext()) {
      final double score = ((Number) rs.next().getProperty("score")).doubleValue();
      assertThat(score).isGreaterThan(0.0);
      count++;
    }
    rs.close();

    assertThat(count).isEqualTo(3);

    gav.drop();
  }

  // ── SQL DDL Tests ────────────────────────────────────────────────────────

  @Test
  void createGraphAnalyticalViewSQL() {
    database.getSchema().createVertexType("City");
    database.getSchema().createEdgeType("ROAD");
    database.begin();
    final MutableVertex a = database.newVertex("City").set("name", "Rome").save();
    final MutableVertex b = database.newVertex("City").set("name", "Milan").save();
    a.newEdge("ROAD", b);
    database.commit();


    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW cityRoads VERTEX TYPES (City) EDGE TYPES (ROAD)");

    // Verify it's persisted in schema
    final var extension = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(extension).isNotNull();
    assertThat(extension.has("cityRoads")).isTrue();
    assertThat(extension.getJSONObject("cityRoads").getString("name")).isEqualTo("cityRoads");

    // Verify it shows up in schema:graphAnalyticalViews
    final ResultSet rs = database.query("sql", "SELECT FROM schema:graphAnalyticalViews");
    boolean found = false;
    while (rs.hasNext()) {
      final var result = rs.next();
      if ("cityRoads".equals(result.getProperty("name"))) {
        found = true;
        break;
      }
    }
    rs.close();
    assertThat(found).isTrue();

    // Clean up
    database.command("sql", "DROP GRAPH ANALYTICAL VIEW cityRoads");
    final var afterDrop = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(afterDrop).isNull();
  }

  @Test
  void createGraphAnalyticalViewWithUpdateMode() {
    database.getSchema().createVertexType("Sensor");
    database.getSchema().createEdgeType("FEEDS");
    database.begin();
    database.newVertex("Sensor").set("name", "S1").save();
    database.commit();


    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW sensorNet VERTEX TYPES (Sensor) EDGE TYPES (FEEDS) UPDATE MODE SYNCHRONOUS");

    final var extension = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(extension.getJSONObject("sensorNet").getString("updateMode")).isEqualTo("SYNCHRONOUS");

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW sensorNet");
  }

  @Test
  void createGraphAnalyticalViewIfNotExists() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");


    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW testView");

    // Second creation with IF NOT EXISTS should not throw
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW IF NOT EXISTS testView");

    // Cleanup
    database.command("sql", "DROP GRAPH ANALYTICAL VIEW testView");
  }

  @Test
  void dropGraphAnalyticalViewIfExists() {
    // Drop non-existent with IF EXISTS should not throw
    database.command("sql", "DROP GRAPH ANALYTICAL VIEW IF EXISTS nonExistentView");
  }

  @Test
  void createGraphAnalyticalViewWithProperties() {
    database.getSchema().createVertexType("Product");
    database.getSchema().createEdgeType("SIMILAR");
    database.begin();
    database.newVertex("Product").set("name", "Widget").set("price", 9.99).save();
    database.commit();


    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW productGraph VERTEX TYPES (Product) EDGE TYPES (SIMILAR) PROPERTIES (name, price)");

    final var extension = database.getSchema().getExtension("graphAnalyticalViews");
    final var def = extension.getJSONObject("productGraph");
    assertThat(def.getJSONArray("propertyFilter").length()).isEqualTo(2);
    assertThat(def.getJSONArray("propertyFilter").getString(0)).isEqualTo("name");
    assertThat(def.getJSONArray("propertyFilter").getString(1)).isEqualTo("price");

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW productGraph");
  }

  @Test
  void schemaGraphAnalyticalViewsQuery() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");


    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW socialGraph VERTEX TYPES (Person) EDGE TYPES (KNOWS) UPDATE MODE SYNCHRONOUS");

    final ResultSet rs = database.query("sql", "SELECT FROM schema:graphAnalyticalViews WHERE name = 'socialGraph'");
    assertThat(rs.hasNext()).isTrue();
    final var result = rs.next();
    assertThat((String) result.getProperty("name")).isEqualTo("socialGraph");
    assertThat((String) result.getProperty("updateMode")).isEqualTo("SYNCHRONOUS");
    rs.close();

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW socialGraph");
  }

  @Test
  void gavRestoredOnDatabaseReopen() {
    // Setup: create types and data
    database.getSchema().createVertexType("City");
    database.getSchema().createEdgeType("ROAD");
    database.begin();
    final MutableVertex a = database.newVertex("City").set("name", "Rome").save();
    final MutableVertex b = database.newVertex("City").set("name", "Milan").save();
    a.newEdge("ROAD", b);
    database.commit();

    // Create GAV via SQL (persists definition to schema extensions)
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW cityRoads VERTEX TYPES (City) EDGE TYPES (ROAD)");

    // Verify schema extension was persisted
    assertThat(database.getSchema().getExtension("graphAnalyticalViews")).isNotNull();

    // Close database
    final String dbPath = database.getDatabasePath();
    database.close();

    // Reopen database — restoreAll is called during open()
    final DatabaseFactory factory2 = new DatabaseFactory(dbPath);
    final Database db2 = factory2.open();
    try {
      // Verify the GAV was restored in the in-memory registry (async build)
      final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(db2, "cityRoads");
      assertThat(restored).isNotNull();
      assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
      assertThat(restored.getNodeCount()).isEqualTo(2);
      assertThat(restored.getEdgeCount()).isEqualTo(1);

      // Clean up
      db2.command("sql", "DROP GRAPH ANALYTICAL VIEW cityRoads");
    } finally {
      db2.close();
    }

    // Reopen database with the original factory for TestHelper cleanup
    database = new DatabaseFactory(dbPath).open();
  }

  /**
   * Regression for issue #5788: by default, {@code restoreAll()} triggers the async rebuild of a
   * persisted GAV and returns immediately - the query that reopened the database races the
   * background rebuild and always loses, so it never benefits from the view it paid to restore.
   * <p>
   * Setting {@link GlobalConfiguration#GAV_RESTORE_AWAIT_TIMEOUT} makes {@code open()} block,
   * bounded by the configured budget, until every restored GAV reaches {@code READY} - so the
   * session that pays for the rebuild is the session that benefits from it.
   */
  @Test
  void gavRestoreAwaitTimeoutBlocksOpenUntilViewsAreReady() {
    database.getSchema().createVertexType("City");
    database.getSchema().createEdgeType("ROAD");
    database.begin();
    final List<RID> ids = new ArrayList<>();
    for (int i = 0; i < 300; i++)
      ids.add(database.newVertex("City").set("name", "C" + i).save().getIdentity());
    for (int i = 0; i < ids.size() - 1; i++)
      ids.get(i).asVertex().modify().newEdge("ROAD", ids.get(i + 1).asVertex());
    database.commit();

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW cityRoadsAwait VERTEX TYPES (City) EDGE TYPES (ROAD)");

    final String dbPath = database.getDatabasePath();
    database.close();

    final Object defaultTimeout = GlobalConfiguration.GAV_RESTORE_AWAIT_TIMEOUT.getValue();
    GlobalConfiguration.GAV_RESTORE_AWAIT_TIMEOUT.setValue(10_000L);
    try {
      final DatabaseFactory factory2 = new DatabaseFactory(dbPath);
      final Database db2 = factory2.open();
      try {
        // No awaitReady() call here: open() must already have blocked until the restore finished.
        final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(db2, "cityRoadsAwait");
        assertThat(restored).isNotNull();
        assertThat(restored.isReady())
            .as("open() should block until the restored GAV is READY when GAV_RESTORE_AWAIT_TIMEOUT > 0")
            .isTrue();
        assertThat(restored.getNodeCount()).isEqualTo(300);
        assertThat(restored.getEdgeCount()).isEqualTo(299);

        db2.command("sql", "DROP GRAPH ANALYTICAL VIEW cityRoadsAwait");
      } finally {
        db2.close();
      }
    } finally {
      GlobalConfiguration.GAV_RESTORE_AWAIT_TIMEOUT.setValue(defaultTimeout);
    }

    database = new DatabaseFactory(dbPath).open();
  }

  /**
   * Regression for issue #4180: closing a database with a persisted GAV while the asynchronous
   * build kicked off by CREATE / restoreAll is still queued or running must not log a SEVERE
   * "Async build of GraphAnalyticalView failed" line, and reopening must restore the view cleanly.
   * <p>
   * The test installs a JUL handler that fails the test if any SEVERE record is emitted by the
   * GAV machinery during the close+reopen cycle, then runs several open/close iterations to give
   * the close-during-build race plenty of opportunities to fire.
   */
  @Test
  void issue4180_closeDuringAsyncBuildDoesNotLogSevere() throws Exception {
    database.getSchema().createVertexType("City");
    database.getSchema().createEdgeType("ROAD");
    database.begin();
    final List<RID> ids = new ArrayList<>();
    for (int i = 0; i < 200; i++)
      ids.add(database.newVertex("City").set("name", "C" + i).save().getIdentity());
    for (int i = 0; i < ids.size() - 1; i++)
      ids.get(i).asVertex().modify().newEdge("ROAD", ids.get(i + 1).asVertex());
    database.commit();

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW cityRoads4180 VERTEX TYPES (City) EDGE TYPES (ROAD)");

    final String dbPath = database.getDatabasePath();

    final List<LogRecord> severe = new ArrayList<>();
    final Logger root = Logger.getLogger("");
    final Handler captureHandler = new Handler() {
      @Override public void publish(final LogRecord r) {
        if (r.getLevel().intValue() >= Level.SEVERE.intValue()) {
          final String msg = r.getMessage();
          if (msg != null && msg.contains("GraphAnalyticalView"))
            synchronized (severe) { severe.add(r); }
        }
      }
      @Override public void flush() { }
      @Override public void close() { }
    };
    root.addHandler(captureHandler);
    try {
      // Close immediately after CREATE — the async build typically has not even started.
      database.close();

      // A few open/close cycles let restoreAll race the close path repeatedly.
      for (int i = 0; i < 3; i++) {
        final DatabaseFactory f = new DatabaseFactory(dbPath);
        final Database db = f.open();
        try {
          final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(db, "cityRoads4180");
          assertThat(restored).isNotNull();
          // Closing without awaiting ready forces the close-vs-build race in the close path.
        } finally {
          db.close();
        }
      }

      // Final reopen with TestHelper's tracked database for clean teardown.
      database = new DatabaseFactory(dbPath).open();
      final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "cityRoads4180");
      assertThat(restored).isNotNull();
      assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
      assertThat(restored.getNodeCount()).isEqualTo(200);
      assertThat(restored.getEdgeCount()).isEqualTo(199);
      database.command("sql", "DROP GRAPH ANALYTICAL VIEW cityRoads4180");
    } finally {
      root.removeHandler(captureHandler);
    }

    // No SEVERE log lines from the GAV machinery: shutdown waited for in-flight builds.
    synchronized (severe) {
      assertThat(severe)
          .as("issue #4180: close/reopen cycle should not emit SEVERE GAV log entries; got: " + severe)
          .isEmpty();
    }
  }

  // --- CSR persistence across reopen (issue #6583) tests ---

  /**
   * Regression for issue #6583: a Graph Analytical View's CSR was rebuilt by a full graph scan on
   * every open, so a session that never queried it still paid the whole scan cost at close (the
   * async rebuild triggered by {@code restoreAll()} is awaited by {@code shutdown()}).
   * <p>
   * When nothing has been committed to the database between a clean close and the next open, the
   * CSR persisted at close time must be reused as-is: no rebuild, verified here via
   * {@link GraphAnalyticalView#isRestoredFromPersistedCsr()}. The test also exercises vertex
   * properties (STRING + INT columns), edge properties (DOUBLE column via the bwdToFwd index) and
   * the BFS/RCM reordering permutation, to confirm the persisted format round-trips every part of
   * the CSR, not just the adjacency arrays.
   */
  @Test
  void csrPersistedAtCleanCloseIsReusedOnReopenWithoutRebuilding() {
    database.getSchema().createVertexType("Person").createProperty("name", Type.STRING);
    database.getSchema().getType("Person").createProperty("age", Type.INTEGER);
    database.getSchema().createEdgeType("FOLLOWS").createProperty("weight", Type.DOUBLE);

    database.begin();
    final List<RID> ids = new ArrayList<>();
    for (int i = 0; i < 20; i++)
      ids.add(database.newVertex("Person").set("name", "P" + i).set("age", 20 + i).save().getIdentity());
    for (int i = 0; i < ids.size() - 1; i++)
      ids.get(i).asVertex().modify().newEdge("FOLLOWS", ids.get(i + 1).asVertex(), "weight", (double) i);
    // A couple of extra edges so the graph isn't a plain chain (exercises BFS/RCM reordering).
    ids.get(0).asVertex().modify().newEdge("FOLLOWS", ids.get(10).asVertex(), "weight", 99.0);
    ids.get(5).asVertex().modify().newEdge("FOLLOWS", ids.get(2).asVertex(), "weight", 42.0);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("csr-persist-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name", "age")
        .withEdgeProperties("weight")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.isRestoredFromPersistedCsr()).isFalse();

    final int expectedNodeCount = gav.getNodeCount();
    final int expectedEdgeCount = gav.getEdgeCount();
    final int p0 = gav.getNodeId(ids.get(0));
    final int p1 = gav.getNodeId(ids.get(1));
    final int[] expectedP0Out = gav.getVertices(p0, Vertex.DIRECTION.OUT, "FOLLOWS");
    Arrays.sort(expectedP0Out);
    final Object expectedName = gav.getProperty(p1, "name");
    final Object expectedAge = gav.getProperty(p1, "age");
    final double[] expectedWeights = gav.edgeWeightsForSlice(p0, Vertex.DIRECTION.OUT, "FOLLOWS", "weight", -1.0, null).weights();

    final String dbPath = database.getDatabasePath();
    database.close();

    final Database db2 = new DatabaseFactory(dbPath).open();
    try {
      final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(db2, "csr-persist-test");
      assertThat(restored).isNotNull();
      assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();

      assertThat(restored.isRestoredFromPersistedCsr())
          .as("nothing was committed between close and reopen: the persisted CSR must be reused, not rebuilt")
          .isTrue();

      assertThat(restored.getNodeCount()).isEqualTo(expectedNodeCount);
      assertThat(restored.getEdgeCount()).isEqualTo(expectedEdgeCount);

      final int restoredP0 = restored.getNodeId(ids.get(0));
      final int restoredP1 = restored.getNodeId(ids.get(1));
      final int[] restoredP0Out = restored.getVertices(restoredP0, Vertex.DIRECTION.OUT, "FOLLOWS");
      Arrays.sort(restoredP0Out);

      assertThat(restoredP0Out).isEqualTo(expectedP0Out);
      assertThat(restored.getProperty(restoredP1, "name")).isEqualTo(expectedName);
      assertThat(restored.getProperty(restoredP1, "age")).isEqualTo(expectedAge);
      assertThat(restored.edgeWeightsForSlice(restoredP0, Vertex.DIRECTION.OUT, "FOLLOWS", "weight", -1.0, null).weights())
          .isEqualTo(expectedWeights);

      restored.drop();
    } finally {
      db2.close();
    }

    database = new DatabaseFactory(dbPath).open();
  }

  /**
   * Regression for issue #6583 code review: an earlier round replaced {@code DataOutputStream.writeUTF()}
   * (a 64KB modified-UTF-8 cap) with length-prefixed raw UTF-8 encoding specifically so a STRING property
   * value longer than that limit wouldn't make persistence throw. Pins that fix with an actual value past
   * the boundary, round-tripped through persist and restore.
   */
  @Test
  void csrPersistenceRoundTripsAStringPropertyLongerThan64KB() {
    database.getSchema().createVertexType("Person").createProperty("bio", Type.STRING);
    final String longBio = "x".repeat(100_000); // comfortably past writeUTF's 65535-byte modified-UTF-8 cap
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("bio", longBio).save();
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-long-string-test")
        .withVertexTypes("Person")
        .withProperties("bio")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-long-string-test");
    assertThat(restored).isNotNull();
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("persisting a >64KB STRING value must not silently fail and force every reopen back to a rebuild")
        .isTrue();

    final int id = restored.getNodeId(a.getIdentity());
    assertThat(restored.getProperty(id, "bio")).isEqualTo(longBio);

    restored.drop();
  }

  /**
   * Regression for issue #6583: the persisted CSR must only be trusted when the certificate
   * (the database's last committed transaction id as of the build) still matches. A commit that
   * happens after a reopen restores from disk - even one that lands after the fast-path restore -
   * must force the NEXT reopen back onto a full rebuild rather than silently serving stale data.
   */
  @Test
  void csrPersistedCsrIsInvalidatedByMutationAcrossReopens() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    a.newEdge("FOLLOWS", b);
    database.commit();
    final RID bId = b.getIdentity();

    GraphAnalyticalView.builder(database)
        .withName("csr-stale-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    final String dbPath = database.getDatabasePath();
    database.close();

    // First reopen: nothing changed since close, so the fast path restores from disk.
    Database db2 = new DatabaseFactory(dbPath).open();
    GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(db2, "csr-stale-test");
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr()).isTrue();
    assertThat(restored.getNodeCount()).isEqualTo(2);

    // Mutate a covered type — OFF mode flips the view STALE immediately, so it will not be
    // (re)persisted on this close, and the on-disk certificate now describes a superseded state.
    // Vertex handles from the closed first session can't be reused, so re-resolve b by RID.
    db2.begin();
    final MutableVertex c = db2.newVertex("Person").set("name", "Charlie").save();
    ((Vertex) db2.lookupByRID(bId, true)).modify().newEdge("FOLLOWS", c);
    db2.commit();
    assertThat(restored.getStatus()).isEqualTo(GraphAnalyticalView.Status.STALE);
    db2.close();

    // Second reopen: the persisted certificate no longer matches the database's last transaction
    // id, so restoreAll() must fall back to a full rebuild rather than trusting the stale file.
    db2 = new DatabaseFactory(dbPath).open();
    try {
      restored = GraphAnalyticalViewRegistry.get(db2, "csr-stale-test");
      assertThat(restored).isNotNull();
      assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();

      assertThat(restored.isRestoredFromPersistedCsr())
          .as("a commit happened after the CSR was persisted: it must be rebuilt, not reused")
          .isFalse();
      assertThat(restored.getNodeCount()).isEqualTo(3);
      assertThat(restored.getEdgeCount()).isEqualTo(2);

      restored.drop();
    } finally {
      db2.close();
    }

    database = new DatabaseFactory(dbPath).open();
  }

  // --- Lazy CSR restore across reopen (issue #6632, follow-up to #6583) tests ---

  /**
   * Regression for issue #6632: before this fix, {@code restoreAll()} eagerly read and deserialized the
   * whole persisted CSR during {@code database.open()} (the #6583 fast path), so a session that opened a
   * database with a view and never queried it still paid that cost — bounded, but real (up to ~1s at 10M
   * vertices per the issue's own measurements) — for nothing. The read is now deferred to whatever touches
   * the view first: a real data query ({@code checkBuilt()}) or an explicit {@link
   * GraphAnalyticalView#awaitReady}. Verifies the deferral directly: immediately after reopen, before
   * anything queries or awaits the view, it must already report READY (so the query planner routes to it)
   * but NOT yet built (nothing was read from disk yet); the first real query then resolves it
   * transparently, with the same correct data the eager path always returned.
   */
  @Test
  void csrLazyRestoreIsDeferredUntilFirstQuery() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-lazy-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-lazy-test");
    assertThat(restored).isNotNull();

    assertThat(restored.getStatus())
        .as("a plausible persisted CSR must mark the view READY immediately so the query planner uses it")
        .isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(restored.isBuilt())
        .as("but the payload must not be read from disk until something actually needs it")
        .isFalse();

    // First real query: resolves the deferred restore transparently.
    assertThat(restored.getNodeCount()).isEqualTo(2);
    assertThat(restored.getEdgeCount()).isEqualTo(1);
    assertThat(restored.isBuilt()).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("nothing was committed between close and reopen: the deferred read must still find the persisted CSR usable")
        .isTrue();

    restored.drop();
  }

  /**
   * Regression for issue #6632 code review: a second, concurrent query landing after the first has already
   * dispatched the deferred restore, but before it completes, must wait for it too — not throw. The bug
   * this pins: {@code pendingDiskRestore} is a "has this been dispatched yet" flag, cleared for every
   * caller the instant the FIRST one dispatches it; a {@code checkBuilt()} that gated its wait on that flag
   * directly would let a second caller see it already {@code false} and fall straight through to {@code
   * IllegalStateException}, despite the view being legitimately mid-restore rather than actually broken.
   * Two threads call {@code getNodeCount()} at (as close to) the same instant as a {@link CyclicBarrier}
   * can arrange, immediately after reopen; both must return successfully with the correct data.
   */
  @Test
  void csrLazyRestoreConcurrentFirstQueriesBothSucceed() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-lazy-concurrent-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-lazy-concurrent-test");
    assertThat(restored).isNotNull();
    assertThat(restored.isBuilt())
        .as("nothing has triggered the deferred restore yet")
        .isFalse();

    final int threadCount = 2;
    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
    final int[] results = new int[threadCount];
    final Throwable[] failures = new Throwable[threadCount];
    final Thread[] threads = new Thread[threadCount];
    for (int t = 0; t < threadCount; t++) {
      final int idx = t;
      threads[t] = new Thread(() -> {
        try {
          barrier.await(5, TimeUnit.SECONDS);
          results[idx] = restored.getNodeCount();
        } catch (final Throwable e) {
          failures[idx] = e;
        }
      });
      threads[t].start();
    }
    for (final Thread thread : threads)
      thread.join(10_000);

    for (int t = 0; t < threadCount; t++)
      assertThat(failures[t])
          .as("thread %d must not throw while another thread's deferred restore is in flight", t)
          .isNull();
    for (int t = 0; t < threadCount; t++)
      assertThat(results[t]).isEqualTo(2);

    restored.drop();
  }

  /**
   * Regression for issue #6632 code review round 3: {@link GraphTraversalProviderRegistry#awaitAll} is
   * documented as ensuring "all CSR structures are built before running performance-critical queries" -
   * it checks {@code isReady()} first and only falls back to {@code awaitReady()} when that is false. A
   * deferred restore-from-disk reports READY the moment a persisted CSR plausibly applies, before the
   * disk read that actually resolves it has run, so {@code isReady()} alone can no longer tell {@code
   * awaitAll()} there is nothing left to do. Verifies {@code awaitAll()} still resolves the view rather
   * than short-circuiting past it.
   */
  @Test
  void csrLazyRestoreAwaitAllTriggersDeferredRestore() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-lazy-awaitall-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-lazy-awaitall-test");
    assertThat(restored).isNotNull();
    assertThat(restored.isBuilt())
        .as("nothing has triggered the deferred restore yet")
        .isFalse();

    assertThat(GraphTraversalProviderRegistry.awaitAll(database, 10, TimeUnit.SECONDS))
        .as("awaitAll() must resolve a lazy-pending GAV, not short-circuit past it via isReady()")
        .isTrue();

    assertThat(restored.isBuilt())
        .as("awaitAll() must have actually triggered and completed the deferred restore")
        .isTrue();
    assertThat(restored.isRestoredFromPersistedCsr()).isTrue();
    assertThat(restored.getNodeCount()).isEqualTo(2);

    restored.drop();
  }

  /**
   * Regression for issue #6632 code review round 3: {@code build()}/{@code buildAsync()} must clear
   * {@code pendingDiskRestore}, or a later {@code awaitReady()} call (e.g. via {@code awaitAll()}) would
   * still see it set and re-dispatch a redundant restore-from-disk attempt right after a direct rebuild
   * (what {@code REBUILD GRAPH ANALYTICAL VIEW} does - fetch the live instance and call {@code build()}
   * directly) already produced a fresh, authoritative snapshot - silently replacing it with a disk-restored
   * one if the certificate happens to still match (nothing committed since reopen, which a rescan alone
   * does not change).
   */
  @Test
  void csrLazyPendingRestoreSupersededByDirectRebuildIsNotReTriggered() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-lazy-rebuild-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-lazy-rebuild-test");
    assertThat(restored).isNotNull();
    assertThat(restored.isBuilt())
        .as("nothing has triggered the deferred restore yet")
        .isFalse();

    // Simulates REBUILD GRAPH ANALYTICAL VIEW: a direct build() call, bypassing checkBuilt()/awaitReady().
    restored.build();
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("a direct rebuild must produce a fresh scan, not a disk restore")
        .isFalse();
    assertThat(restored.getNodeCount()).isEqualTo(2);

    // A later awaitReady() call (e.g. from awaitAll()) must not re-dispatch the now-superseded deferred
    // restore and silently overwrite the freshly rebuilt snapshot.
    assertThat(restored.awaitReady(5, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("the direct rebuild's snapshot must not have been replaced by a stale disk restore")
        .isFalse();
    assertThat(restored.getNodeCount()).isEqualTo(2);

    restored.drop();
  }

  /**
   * Regression for issue #6641: a follow-up to #6632/#6633. Deferring the CSR read out of {@code open()}
   * left the view reporting {@code READY} (via {@code pendingDiskRestore}) before the restore had actually
   * been verified. When a commit landed in between - invalidating the persisted CSR's freshness certificate
   * - the query that happened to trigger the deferred read discovered the file was unusable only once
   * already committed to the accelerated path, and paid for a full {@code O(V+E)} rebuild synchronously
   * instead of the ordinary OLTP path it would have used before #6632 (when {@code onRelevantCommit()} eagerly
   * marked the view {@code STALE} and provider resolution rejected it up front).
   * <p>
   * The fix moves the "is this actually resolved yet" check to {@link GraphAnalyticalView#isReady()} itself:
   * while a deferred restore is still pending, {@code isReady()} triggers it in the background but reports
   * not-ready for the caller that asks, so {@link GraphTraversalProviderRegistry#findProvider} routes that
   * query to the ordinary path - exactly as an eagerly-marked {@code STALE} view would have. Verifies both
   * that this query-time gate reports not-ready synchronously (no query ever blocks on it) and that the
   * background resolution still reaches the correct, freshly-rebuilt answer afterwards - "never serve stale
   * data" is preserved even though nobody waited for it.
   */
  @Test
  void issue6641_interveningCommitInvalidatesDeferredRestoreWithoutBlockingQuery() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final RID aId = database.newVertex("Person").save().getIdentity();
    final RID bId = database.newVertex("Person").save().getIdentity();
    ((Vertex) database.lookupByRID(aId, true)).modify().newEdge("FOLLOWS", (Vertex) database.lookupByRID(bId, true));
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-6641-commit-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-6641-commit-test");
    assertThat(restored).isNotNull();
    assertThat(restored.getStatus())
        .as("a plausible persisted CSR must still mark the view provisionally READY on reopen (#6632)")
        .isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(restored.isBuilt())
        .as("nothing has triggered the deferred restore yet")
        .isFalse();

    // Invalidates the persisted CSR's freshness certificate - the deferred read, whenever it runs, must
    // find it unusable and require a full rebuild.
    database.begin();
    final RID cId = database.newVertex("Person").save().getIdentity();
    ((Vertex) database.lookupByRID(bId, true)).modify().newEdge("FOLLOWS", (Vertex) database.lookupByRID(cId, true));
    database.commit();

    // The query planner's gate must not hand out a provider it hasn't actually verified is usable: this
    // must return false/null synchronously, without waiting for (or triggering, from the caller's point of
    // view) any O(V+E) rebuild - it only kicks that off in the background.
    //
    // Permits are saturated FIRST, and for exactly the two assertions below: isReady() dispatches the
    // deferred restore and only then reads `status` (deliberately - see its javadoc), so on a fixture this
    // small the whole background chain can resolve inside that window and hand back a legitimately READY
    // view. Parking the dispatched task on BUILD_PERMITS - which it acquires before it reads anything -
    // pins the observation to the instant the gate is actually being asked about, instead of racing it.
    // The lookup does not wait for the restore (arcadedb.gavQueryRestoreAwaitTimeout, issue #9240): this test is about the
    // answer of a lookup that does not.
    database.getConfiguration().setValue(GlobalConfiguration.GAV_QUERY_RESTORE_AWAIT_TIMEOUT, 0L);
    GraphAnalyticalView.acquireAllBuildPermitsForTest();
    try {
      assertThat(restored.isReady())
          .as("issue #6641: a provisionally-READY view with an unresolved deferred restore must not be "
              + "advertised as ready until it is actually verified - the caller has no way to recover once "
              + "committed to a provider that turns out to need a synchronous rebuild")
          .isFalse();
      assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS"))
          .as("issue #6641: the query planner must route to the ordinary OLTP path instead of a provider "
              + "that will block the query through a full rebuild")
          .isNull();
    } finally {
      // Releases exactly the permits acquired above, regardless of whether an assertion failed: they are
      // JVM-wide, and a leaked acquisition would starve every later test in this JVM.
      GraphAnalyticalView.releaseAllBuildPermitsForTest();
    }

    // "Never serve stale data" still holds: the background resolution (triggered above) eventually
    // produces the correct, up-to-date snapshot for whichever query asks next.
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("the certificate mismatch must have forced a real rebuild, not a stale disk restore")
        .isFalse();
    assertThat(restored.getNodeCount()).isEqualTo(3);
    assertThat(restored.getEdgeCount()).isEqualTo(2);
    assertThat(restored.isReady())
        .as("once the background rebuild has completed, the view is genuinely ready")
        .isTrue();
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNotNull();

    restored.drop();
  }

  /**
   * Regression for issue #6641, corrupted-file variant: the same query-time gate must also protect against
   * a persisted CSR that is present and passes its certificate check, but is otherwise unusable (truncated
   * or corrupted) - not only against a certificate invalidated by an intervening commit.
   */
  @Test
  void issue6641_corruptedPersistedCsrInvalidatesDeferredRestoreWithoutBlockingQuery() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-6641-corrupt-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    // fileFor() resolves through the schema (for its filename encoding), so it must run before close().
    final File csrFile = GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-6641-corrupt-test");
    final String dbPath = database.getDatabasePath();
    database.close();

    assertThat(csrFile).exists();
    try (final RandomAccessFile raf = new RandomAccessFile(csrFile, "rw")) {
      raf.setLength(Math.min(raf.length(), 64));
    }

    database = new DatabaseFactory(dbPath).open();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-6641-corrupt-test");
    assertThat(restored).isNotNull();
    assertThat(restored.isBuilt()).isFalse();

    // Permits are saturated for exactly these two assertions - see the sibling commit-variant test above
    // for why isReady() would otherwise race the background chain it dispatches itself.
    database.getConfiguration().setValue(GlobalConfiguration.GAV_QUERY_RESTORE_AWAIT_TIMEOUT, 0L);
    GraphAnalyticalView.acquireAllBuildPermitsForTest();
    try {
      assertThat(restored.isReady())
          .as("issue #6641: a corrupted persisted CSR must not be advertised as ready before it is verified")
          .isFalse();
      assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNull();
    } finally {
      GraphAnalyticalView.releaseAllBuildPermitsForTest();
    }

    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr()).isFalse();
    assertThat(restored.getNodeCount()).isEqualTo(2);
    assertThat(restored.getEdgeCount()).isEqualTo(1);

    restored.drop();
  }

  /**
   * Regression for issue #6641 code review: {@link GraphTraversalProviderRegistry#findProvider} used to
   * call {@code isReady()} before {@code coversEdgeType()} in its scan of registered providers. That was
   * harmless while {@code isReady()} was a pure read, but this PR gives it a side effect - dispatching a
   * pending deferred restore-from-disk in the background (see {@link GraphAnalyticalView#isReady()}) - so
   * checking readiness before coverage meant a query for one view's edge type would eagerly trigger every
   * *other* registered view's deferred restore too, just by virtue of being iterated. That quietly weakens
   * #6632's "a view a session never actually needs shouldn't cost anything" promise for any multi-view
   * database. Verifies the fix (coverage checked first, so {@code isReady()} - and its dispatch - only ever
   * runs on a provider that could actually be selected): with two views covering disjoint edge types, a
   * lookup for one type must not touch the other view's pending restore at all.
   */
  @Test
  void issue6641_findProviderDoesNotTriggerUnrelatedViewsDeferredRestore() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("LIKES");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    a.newEdge("LIKES", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-6641-follows-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();
    GraphAnalyticalView.builder(database)
        .withName("csr-6641-likes-test")
        .withVertexTypes("Person")
        .withEdgeTypes("LIKES")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView follows = GraphAnalyticalViewRegistry.get(database, "csr-6641-follows-test");
    final GraphAnalyticalView likes = GraphAnalyticalViewRegistry.get(database, "csr-6641-likes-test");
    assertThat(follows).isNotNull();
    assertThat(likes).isNotNull();
    assertThat(follows.getStatus())
        .as("both views' persisted CSRs must still be provisionally READY, unresolved, right after reopen")
        .isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(likes.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(follows.isBuilt())
        .as("precondition for the relaxed post-lookup assertion below: FOLLOWS must have nothing loaded yet "
            + "(status READY here is the provisional, pre-dispatch one), so that assertion's READY branch "
            + "can only be satisfied by a restore this lookup itself dispatched, not one already resolved "
            + "before it ran")
        .isFalse();

    // A query for FOLLOWS only: findProvider() must resolve the FOLLOWS view's deferred restore as a side
    // effect of checking it, but must never even look at whether LIKES is ready - it doesn't cover FOLLOWS.
    GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS");

    // The dispatch itself (status flips to BUILDING synchronously, before the background work even starts)
    // happens on findProvider()'s own call stack, but this assertion runs on a SEPARATE, later call: the
    // background restore (a virtual thread, reading a few bytes off disk) can legitimately race ahead and
    // already have flipped status back to READY by the time this line runs, especially under a loaded/
    // throttled CI runner where the main thread can be descheduled right after findProvider() returns.
    // Accept either observation - still-in-flight (BUILDING) or already-resolved (READY with the snapshot
    // actually loaded from the persisted CSR, not the pre-dispatch provisional READY from line 2933-2936) -
    // as proof the dispatch happened. Only the #6641 regression itself (isReady() never dispatching a real
    // candidate's restore at all, leaving it forever in the provisional READY with nothing loaded) fails this.
    assertThat(follows.getStatus() == GraphAnalyticalView.Status.BUILDING || follows.isRestoredFromPersistedCsr())
        .as("the FOLLOWS view was a real candidate for this lookup, so its deferred restore must have been "
            + "dispatched: either still building, or already resolved from the persisted CSR")
        .isTrue();
    assertThat(likes.getStatus())
        .as("issue #6641: the LIKES view does not cover FOLLOWS and must never have been asked about "
            + "readiness at all - its deferred restore must stay untouched")
        .isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(likes.isBuilt())
        .as("untouched means untouched: no restore, no rebuild, nothing read from disk for this view")
        .isFalse();

    assertThat(follows.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(follows.isRestoredFromPersistedCsr()).isTrue();
    assertThat(likes.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(likes.isRestoredFromPersistedCsr()).isTrue();

    follows.drop();
    likes.drop();
  }

  /**
   * Regression for issue #6632: a session that opens a database with a persisted-CSR view and never
   * queries it must not pay for the deferred restore at shutdown() either — shutdown() has no reason to
   * wait for work that was never triggered, and {@code persistCsrIfPossible()} must not attempt to
   * re-persist a snapshot that was never loaded. Confirms the round trip stays intact across such a
   * skipped session: closing without querying must not corrupt or discard the persisted file, and the
   * NEXT reopen must still restore from it correctly.
   */
  @Test
  void csrLazyRestoreNeverTriggeredIsHarmlessAtClose() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-lazy-skip-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-lazy-skip-test")).exists();

    // Reopen again WITHOUT ever touching the view (no query, no awaitReady()) — reopenDatabase() itself
    // closes then reopens, so this session's shutdown() must not choke on the never-triggered restore.
    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-lazy-skip-test");
    assertThat(restored).isNotNull();
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("the skipped session must not have discarded or corrupted the persisted file")
        .isTrue();
    assertThat(restored.getNodeCount()).isEqualTo(2);

    restored.drop();
  }

  /**
   * Regression for issue #6632: if a commit lands on a covered type AFTER reopen but BEFORE anything ever
   * triggers the deferred restore (no query, no {@code awaitReady()} yet — so no change listeners are even
   * registered to see it coming, unlike the already-loaded case), the deferred restore's own fresh
   * certificate re-sample (inside {@code tryRestoreFromPersistedCsr()}, unchanged from #6583) must still
   * catch the mismatch and fall back to a full rebuild rather than serving the now-stale persisted
   * snapshot.
   */
  @Test
  void csrLazyPendingRestoreCatchesAnInterveningCommitBeforeFirstQuery() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();
    final RID bId = b.getIdentity();

    GraphAnalyticalView.builder(database)
        .withName("csr-lazy-invalidate-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-lazy-invalidate-test");
    assertThat(restored).isNotNull();
    assertThat(restored.isBuilt())
        .as("nothing has triggered the deferred restore yet")
        .isFalse();

    // A commit on the covered type, landing while the restore is still pending — no listener is watching
    // for it, since the deferred tryRestoreFromPersistedCsr() hasn't run yet (and so hasn't registered
    // any — mirrors #6583's own onRelevantCommit()/DeltaCollector wiring, which only starts after a
    // successful build).
    database.begin();
    final MutableVertex c = database.newVertex("Person").save();
    ((Vertex) database.lookupByRID(bId, true)).modify().newEdge("FOLLOWS", c);
    database.commit();

    // First query now triggers the deferred restore, which must discover the certificate no longer
    // matches (its own fresh currentLastTransactionId() re-sample, unchanged from #6583) and rebuild.
    assertThat(restored.getNodeCount()).isEqualTo(3);
    assertThat(restored.getEdgeCount()).isEqualTo(2);
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("a commit landed before the first query; the deferred restore must have rebuilt, not served stale data")
        .isFalse();

    restored.drop();
  }

  /**
   * Regression for issue #6636: a direct {@code build()} (e.g. {@code REBUILD GRAPH ANALYTICAL VIEW})
   * that runs and completes WHILE a deferred restore-from-disk is already dispatched and in flight - not
   * merely pending, unlike {@link #csrLazyPendingRestoreSupersededByDirectRebuildIsNotReTriggered} - must
   * not have its fresh snapshot overwritten once the in-flight restore finally gets a chance to run.
   * <p>
   * {@code build()} is not gated by {@code BUILD_PERMITS}, so it can complete before an already-dispatched
   * restore even starts reading the file. If nothing was committed in the meantime, the restore's freshness
   * certificate still matches the database's current state, so - without a fix - it "succeeds" and clobbers
   * the just-rebuilt snapshot with the persisted one, misreporting {@code isRestoredFromPersistedCsr()}.
   * <p>
   * Saturates the shared {@code BUILD_PERMITS} semaphore (via the test-only hook) so the dispatched
   * restore's background task parks right before it would read the file, then lands {@code build()} while
   * it is stuck there, then releases the permits and lets the restore run to completion.
   */
  @Test
  void csrLazyRestoreInFlightSupersededByDirectBuildIsNotOverwritten() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-lazy-inflight-race-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-lazy-inflight-race-test");
    assertThat(restored).isNotNull();
    assertThat(restored.isBuilt())
        .as("nothing has triggered the deferred restore yet")
        .isFalse();

    GraphAnalyticalView.acquireAllBuildPermitsForTest();
    final Thread restoreTrigger = new Thread(() -> restored.awaitReady(10, TimeUnit.SECONDS));
    try {
      restoreTrigger.start();
      final long dispatchDeadline = System.currentTimeMillis() + 5_000;
      while (!restored.isDeferredRestoreInFlightForTest() && System.currentTimeMillis() < dispatchDeadline)
        Thread.sleep(5);
      assertThat(restored.isDeferredRestoreInFlightForTest())
          .as("the deferred restore must have dispatched and be parked waiting for a build permit")
          .isTrue();

      // Simulates REBUILD GRAPH ANALYTICAL VIEW: a direct build() call, bypassing checkBuilt()/awaitReady()
      // and BUILD_PERMITS, running to completion while the restore above is still stuck acquiring a permit.
      restored.build();
      assertThat(restored.isRestoredFromPersistedCsr())
          .as("a direct rebuild must produce a fresh scan, not a disk restore")
          .isFalse();
      assertThat(restored.getNodeCount()).isEqualTo(2);
    } finally {
      // Releases exactly the permits acquired above, regardless of whether an assertion failed.
      GraphAnalyticalView.releaseAllBuildPermitsForTest();
    }
    restoreTrigger.join(10_000);

    // The deferred restore, once unparked, must discover it was superseded by the fresher direct build()
    // and discard its own (redundant, certificate-matching) result rather than overwriting it.
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("the direct rebuild's snapshot must win over the in-flight deferred restore, even though the restore's own certificate still matched")
        .isFalse();
    assertThat(restored.getNodeCount()).isEqualTo(2);

    restored.drop();
  }

  /**
   * Regression for issue #6583 code review: {@code GAV_PERSIST_CSR=false} must suppress persistence
   * entirely - no file written at close, and a reopen must fall back to the full rebuild rather than
   * finding (and trusting) a leftover file from before the setting was flipped off.
   */
  @Test
  void csrPersistDisabledByConfigWritesNoFileAndForcesRebuild() {
    final Object defaultValue = GlobalConfiguration.GAV_PERSIST_CSR.getValue();
    GlobalConfiguration.GAV_PERSIST_CSR.setValue(false);
    try {
      database.getSchema().createVertexType("Person");
      database.getSchema().createEdgeType("FOLLOWS");
      database.begin();
      final MutableVertex a = database.newVertex("Person").save();
      final MutableVertex b = database.newVertex("Person").save();
      a.newEdge("FOLLOWS", b);
      database.commit();

      GraphAnalyticalView.builder(database)
          .withName("csr-persist-disabled-test")
          .withVertexTypes("Person")
          .withEdgeTypes("FOLLOWS")
          .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
          .build();

      reopenDatabase();

      assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-persist-disabled-test")).doesNotExist();

      final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-persist-disabled-test");
      assertThat(restored).isNotNull();
      assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
      assertThat(restored.isRestoredFromPersistedCsr()).isFalse();
      assertThat(restored.getNodeCount()).isEqualTo(2);

      restored.drop();
    } finally {
      GlobalConfiguration.GAV_PERSIST_CSR.setValue(defaultValue);
    }
  }

  /**
   * Regression for issue #6583 code review: {@code build(vertexTypes, edgeTypes)} - unlike {@code
   * buildAsync()}/{@code onRelevantCommit()}/{@code applyDelta()}'s rebuild, which each open a fresh
   * transaction on a dedicated worker thread AFTER sampling the certificate - runs its scan on whatever
   * transaction is already active on the calling thread (this is what {@code REBUILD GRAPH ANALYTICAL VIEW}
   * and a direct {@code build()} call both do). Under {@code REPEATABLE_READ}, a transaction that was already
   * open before this call may have cached pages the scan is about to read, so it could miss a commit that
   * landed between that transaction's own begin() and this call - while the certificate sampled here would
   * still claim full coverage. The resulting snapshot must never be persisted in that situation, regardless
   * of whether an actual missed commit occurred: there is no way to tell from here whether it did.
   */
  @Test
  void syncBuildUnderAnAlreadyActiveRepeatableReadTransactionIsNeverPersisted() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("csr-repeatable-read-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();
    assertThat(gav.getNodeCount()).isEqualTo(2);

    final Database.TRANSACTION_ISOLATION_LEVEL original = database.getTransactionIsolationLevel();
    database.setTransactionIsolationLevel(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      database.begin();
      try {
        // Rescans on THIS already-active transaction, exactly the REBUILD GRAPH ANALYTICAL VIEW / direct
        // build() path the review flagged - the certificate sampled inside build() cannot vouch for what
        // this transaction may have already cached before this call.
        gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });
      } finally {
        database.commit();
      }
    } finally {
      database.setTransactionIsolationLevel(original);
    }

    gav.shutdown();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-repeatable-read-test"))
        .as("a synchronous build() scanned under an already-active REPEATABLE_READ transaction must never be "
            + "persisted: its certificate cannot be trusted to describe what the scan actually saw")
        .doesNotExist();

    gav.drop();
  }

  /**
   * Regression for issue #6583, raised in review by the issue's original reporter: the certificate is an
   * equality test against {@code TransactionManager.getLastTransactionId()}, which is NOT guaranteed
   * monotonic across a lost or corrupted recency marker - a clean close removes the WAL, so the marker is
   * the sole durable record at that point, and its loss resets the counter to climb back from ~0, through
   * every value it held before, including one a stale persisted CSR might still carry as its certificate.
   * {@code isRecencySignalReliable()} must be false whenever that marker is missing with nothing to recover
   * it from, and the disk-restore fast path must refuse to trust ANY certificate match while it is false -
   * not just this test's case, where the numbers don't even happen to collide, but structurally, so a
   * later coincidental collision can never be silently accepted either.
   */
  @Test
  void lostRecencyMarkerForcesRebuildRatherThanTrustingAPossiblyStaleCertificate() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-lost-marker-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    final String dbPath = database.getDatabasePath();
    database.close();

    // Simulate a lost/corrupted recency marker. A clean close already removed the WAL, so this file was
    // the sole durable record of "last committed transaction id" - without it, the next open cannot tell
    // a genuinely empty database apart from one that lost its history.
    final File markerFile = new File(dbPath, TransactionManager.LAST_TX_ID_FILE_NAME);
    assertThat(markerFile).exists();
    assertThat(markerFile.delete()).isTrue();

    final Database db2 = new DatabaseFactory(dbPath).open();
    try {
      assertThat(((DatabaseInternal) db2).getTransactionManager().isRecencySignalReliable())
          .as("a missing recency marker with no WAL to recover from must not be treated as a reliable signal")
          .isFalse();

      final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(db2, "csr-lost-marker-test");
      assertThat(restored).isNotNull();
      assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
      assertThat(restored.isRestoredFromPersistedCsr())
          .as("an unreliable recency signal must never certify a persisted CSR, however the numbers compare")
          .isFalse();
      assertThat(restored.getNodeCount()).isEqualTo(2);

      restored.drop();
    } finally {
      db2.close();
    }

    database = new DatabaseFactory(dbPath).open();
  }

  /**
   * Regression for issue #6583 code review (raised in the tenth-round pass): the certificate is sound only
   * where {@code TransactionManager.getLastTransactionId()} reflects every commit that could have touched a
   * covered type. That holds for a standalone database or an HA leader - the only paths that call {@code
   * getNextTransactionId()} - but {@code TransactionManager.applyChanges()}, the path replicated commits are
   * applied through on a follower, never advances that counter. A follower's certificate would therefore
   * freeze at whatever value it had when a snapshot was built and "match" on every later reopen no matter how
   * much further replicated data has landed since - unlike the lost-recency-marker case, this one never
   * self-heals. Both {@code persistCsrIfPossible()} and {@code tryRestoreFromPersistedCsr()} must refuse
   * outright on a non-leader replica, mirroring the existing leader-only gate on {@code
   * TimeSeriesMaintenanceScheduler}'s destructive maintenance.
   */
  @Test
  void csrPersistenceIsLeaderOnlyUnderHA() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final DatabaseInternal realDb = (DatabaseInternal) database;
    final DatabaseInternal followerView = nodeView(realDb, false);

    // A follower must never persist, even though the view itself builds and reads normally - a follower
    // still serves reads, it just can't certify a CSR against a counter replicated commits don't advance.
    final GraphAnalyticalView followerGav = GraphAnalyticalView.builder(followerView)
        .withName("csr-ha-persist-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();
    assertThat(followerGav.getNodeCount()).isEqualTo(2);
    followerGav.shutdown();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-ha-persist-test"))
        .as("a follower's certificate is unsound and must never be persisted")
        .doesNotExist();
    GraphAnalyticalViewPersistence.remove(database, "csr-ha-persist-test");

    // A leader (standalone == always leader) persists a real, valid file...
    final GraphAnalyticalView leaderGav = GraphAnalyticalView.builder(database)
        .withName("csr-ha-restore-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();
    leaderGav.shutdown();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-ha-restore-test")).exists();

    // ...but a node that is a follower must still refuse to restore it, even though the certificate would
    // otherwise match exactly (nothing committed in between).
    final GraphAnalyticalViewBuilder followerBuilder = GraphAnalyticalView.builder(followerView)
        .withName("csr-ha-restore-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .skipPersistence();
    final GraphAnalyticalView followerRestored = followerBuilder.restoreFromDiskOrBuildAsync();
    assertThat(followerRestored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(followerRestored.isRestoredFromPersistedCsr())
        .as("a follower must never trust a persisted CSR's certificate, even when it would otherwise match exactly")
        .isFalse();
    assertThat(followerRestored.getNodeCount()).isEqualTo(2);

    followerRestored.drop();
    leaderGav.drop();
  }

  /**
   * A view of the database that only differs in being replicated, and in whether this node leads. Avoids pulling a
   * mocking framework into the engine module just to flip two flags (same approach used by
   * LSMVectorIndexAutoCompactionTest/GraphBatchRegressionTest.ReplicatedCommitEvery).
   */
  private static DatabaseInternal nodeView(final DatabaseInternal delegate, final boolean leader) {
    return (DatabaseInternal) Proxy.newProxyInstance(DatabaseInternal.class.getClassLoader(),
        new Class<?>[] { DatabaseInternal.class }, (proxy, method, args) -> {
          if (args == null || args.length == 0)
            switch (method.getName()) {
            case "isReplicated" -> {
              return Boolean.TRUE;
            }
            case "isLeader" -> {
              return leader;
            }
            // This view is the replicated instance the view was handed, so it answers for itself (issue #11021). Delegated, the
            // question would resolve the real database's own wrapper, which is not this view
            case "isFollower" -> {
              return !leader;
            }
            }
          try {
            return method.invoke(delegate, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }

  /**
   * Regression for issue #6583 code review: {@code build(vertexTypes, edgeTypes)} lets a caller rescan a
   * NAMED, registered view with a scope narrower than it was constructed with - the constructor's
   * vertexTypes/edgeTypes fields are final and never updated to match. Persisting the resulting snapshot
   * must record the scope actually scanned, not the view's original (wider) construction-time fields:
   * otherwise the file's header would claim the view's full original coverage while the payload only
   * covers the narrower rescan, and a reopen could restore that mismatch silently - READY, but serving
   * less than what {@code coversVertexType()}/{@code coversEdgeType()} claim.
   */
  @Test
  void rescanningWithANarrowerScopePersistsThatNarrowerScopeNotTheConstructionTimeOne() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createVertexType("Company");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("WORKS_AT");

    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    final MutableVertex c = database.newVertex("Company").save();
    a.newEdge("FOLLOWS", b);
    a.newEdge("WORKS_AT", c);
    database.commit();

    // Constructed covering BOTH vertex types and BOTH edge types.
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("csr-scope-mismatch-test")
        .withVertexTypes("Person", "Company")
        .withEdgeTypes("FOLLOWS", "WORKS_AT")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();
    assertThat(gav.getNodeCount()).isEqualTo(3);
    assertThat(gav.getEdgeCount()).isEqualTo(2);

    // Directly rescan with a NARROWER scope than construction - bypasses the builder and the SQL REBUILD
    // path, which is exactly why this needs its own coverage.
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });
    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-scope-mismatch-test");
    assertThat(restored).isNotNull();
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();

    // The view's own construction-time scope (Person+Company, FOLLOWS+WORKS_AT) no longer matches what
    // was actually persisted (Person only, FOLLOWS only), so the certificate/definition check in load()
    // must reject the file and fall back to a full rebuild under the view's REAL, full scope - not restore
    // the narrower snapshot while claiming full coverage.
    assertThat(restored.isRestoredFromPersistedCsr())
        .as("a persisted narrower-scope snapshot must never be silently served as the view's full construction-time scope")
        .isFalse();
    assertThat(restored.getNodeCount()).isEqualTo(3);
    assertThat(restored.getEdgeCount()).isEqualTo(2);

    restored.drop();
  }

  /**
   * Regression for issue #6583 code review: a GAV name is a schema-privileged user's choice of SQL
   * identifier, not validated against path separators anywhere upstream, so {@code fileFor()} must not
   * let a name like {@code ../../../tmp/evil} escape the database directory - which would otherwise give
   * {@code save()}/{@code delete()} an arbitrary-file write/delete primitive.
   */
  @Test
  void csrFilePathStaysUnderDatabaseDirectoryEvenForATraversalName() throws Exception {
    final String maliciousName = "../../../../tmp/arcadedb-issue-6583-traversal-marker";

    final File csrFile = GraphAnalyticalViewCSRPersistence.fileFor(database, maliciousName);

    final String databaseCanonicalPath = new File(database.getDatabasePath()).getCanonicalPath();
    assertThat(csrFile.getCanonicalPath())
        .as("the resolved CSR file must stay a direct child of the database directory regardless of the view name")
        .isEqualTo(databaseCanonicalPath + File.separator + csrFile.getName());
    assertThat(csrFile.getParentFile().getCanonicalPath()).isEqualTo(databaseCanonicalPath);

    database.getSchema().createVertexType("Person");
    database.begin();
    database.newVertex("Person").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName(maliciousName)
        .withVertexTypes("Person")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();
    gav.shutdown(); // persists the CSR to disk

    assertThat(csrFile).exists();
    assertThat(new File("/tmp/arcadedb-issue-6583-traversal-marker.csr"))
        .as("the traversal segments must never resolve outside the database directory")
        .doesNotExist();

    gav.drop();
  }

  /**
   * Regression for issue #6583 code review: {@code drop()} must remove the persisted CSR file, not just
   * the schema definition, so a later view created under the same name never risks loading a stale file
   * left over from a previous, unrelated view.
   */
  @Test
  void dropDeletesPersistedCsrFile() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("csr-drop-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-drop-test");
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-drop-test")).exists();

    restored.drop();

    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-drop-test")).doesNotExist();
  }

  /**
   * Regression for issue #6583 code review: a corrupted persisted CSR (truncated, or with a flipped byte
   * that survives the header checks but fails the CRC) must be treated exactly like a missing file - fall
   * back to a full rebuild - rather than propagating a parse failure or, worse, silently serving garbage.
   */
  @Test
  void truncatedPersistedCsrFallsBackToRebuild() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    GraphAnalyticalView.builder(database)
        .withName("csr-corrupt-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    // fileFor() resolves through the schema (for its filename encoding), so it must run before close().
    final File csrFile = GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-corrupt-test");
    final String dbPath = database.getDatabasePath();
    database.close();

    assertThat(csrFile).exists();
    // Truncate the file to a few bytes past its header — the certificate check passes (it's still there),
    // but the payload it points into is gone.
    try (final RandomAccessFile raf = new RandomAccessFile(csrFile, "rw")) {
      raf.setLength(Math.min(raf.length(), 64));
    }

    database = new DatabaseFactory(dbPath).open();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "csr-corrupt-test");
    assertThat(restored).isNotNull();
    assertThat(restored.awaitReady(10, TimeUnit.SECONDS)).isTrue();

    assertThat(restored.isRestoredFromPersistedCsr())
        .as("a truncated file must not be trusted, even though its header/certificate is intact")
        .isFalse();
    assertThat(restored.getNodeCount()).isEqualTo(2);
    assertThat(restored.getEdgeCount()).isEqualTo(1);

    restored.drop();
  }

  /**
   * Regression for issue #6583 code review: when the database has a {@link com.arcadedb.database.DataEncryption}
   * configured, the persisted CSR must not leak record data in cleartext to a plain file beside it. Verifies both that
   * a distinctive property value never appears verbatim in the persisted file's bytes, and that the round
   * trip through encrypt-at-persist/decrypt-at-restore still produces the exact same data.
   * <p>
   * Exercises {@link GraphAnalyticalView#shutdown()} (persists, without closing the whole database) and
   * {@link GraphAnalyticalViewCSRPersistence#load} directly rather than a full close/reopen cycle, because
   * {@code setDataEncryption()} on a freshly reopened database instance would otherwise race the
   * {@code restoreAll()} disk-restore attempt that already ran during {@code open()} - the point here is
   * the codec's own encrypt/decrypt round trip, which this reaches deterministically.
   */
  @Test
  void csrPersistenceEncryptsPayloadWhenDatabaseHasDataEncryptionConfigured() throws Exception {
    final SecretKey key = DefaultDataEncryption.getSecretKeyFromPasswordUsingDefaults("password", "salt");
    database.setDataEncryption(DefaultDataEncryption.useDefaults(key));

    database.getSchema().createVertexType("Person").createProperty("name", Type.STRING);
    database.begin();
    final String secretName = "Zzq7vXk9SensitiveMarker42";
    database.newVertex("Person").set("name", secretName).save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("csr-encrypted-test")
        .withVertexTypes("Person")
        .withProperties("name")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .build();

    final long asOfTransactionId = ((DatabaseInternal) database).getTransactionManager().getLastTransactionId();
    gav.shutdown(); // persists the CSR to disk (view is READY, no pending overlay changes)

    final File csrFile = GraphAnalyticalViewCSRPersistence.fileFor(database, "csr-encrypted-test");
    assertThat(csrFile).exists();
    final byte[] fileBytes = Files.readAllBytes(csrFile.toPath());
    assertThat(new String(fileBytes, StandardCharsets.ISO_8859_1))
        .as("the persisted CSR must not contain the plaintext property value when encryption is configured")
        .doesNotContain(secretName);

    final GraphAnalyticalView.Snapshot restored = GraphAnalyticalViewCSRPersistence.load(database, "csr-encrypted-test",
        new String[] { "Person" }, null, new String[] { "name" }, null, asOfTransactionId, 0L);
    assertThat(restored).as("the persisted CSR must decrypt and parse back correctly").isNotNull();
    assertThat(restored.nodeMapping.size()).isEqualTo(1);
    assertThat(restored.bucketColumns[0].getValue(0, "name")).isEqualTo(secretName);

    gav.drop();
    database.setDataEncryption(null);
  }

  // --- Incremental update (delta overlay) tests ---

  @Test
  void incrementalAddVertexAndEdge() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("inc-add-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    // Add a new vertex + edge in a new transaction
    database.begin();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    bob.asVertex().modify().newEdge("FOLLOWS", charlie);
    database.commit();

    // SYNCHRONOUS: overlay applied immediately, no wait needed
    assertThat(gav.getNodeCount()).isEqualTo(3);
    assertThat(gav.getEdgeCount()).isEqualTo(2);

    // The new vertex should be resolvable
    final int charlieId = gav.getNodeId(charlie.getIdentity());
    assertThat(charlieId).isGreaterThanOrEqualTo(0);

    // Bob should now have Charlie as an out-neighbor
    final int bobId = gav.getNodeId(bob.getIdentity());
    final int[] bobOutNeighbors = gav.getVertices(bobId, Vertex.DIRECTION.OUT, "FOLLOWS");
    assertThat(bobOutNeighbors).contains(charlieId);

    gav.drop();
  }

  @Test
  void incrementalPropertyUpdate() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").set("age", 30).save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("inc-prop-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name", "age")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    assertThat(gav.getProperty(aliceId, "name")).isEqualTo("Alice");
    assertThat(gav.getProperty(aliceId, "age")).isEqualTo(30);

    // Update property in a new transaction
    database.begin();
    alice.asVertex().modify().set("age", 31).save();
    database.commit();

    // SYNCHRONOUS: property updated via overlay immediately
    assertThat(gav.getProperty(aliceId, "age")).isEqualTo(31);
    assertThat(gav.getProperty(aliceId, "name")).isEqualTo("Alice"); // unchanged

    gav.drop();
  }

  @Test
  void incrementalMultipleTransactions() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("inc-multi-tx")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(1);

    // First incremental tx
    database.begin();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.asVertex().modify().newEdge("FOLLOWS", bob);
    database.commit();

    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    // Second incremental tx
    database.begin();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    bob.asVertex().modify().newEdge("FOLLOWS", charlie);
    database.commit();

    assertThat(gav.getNodeCount()).isEqualTo(3);
    assertThat(gav.getEdgeCount()).isEqualTo(2);

    // Verify connectivity
    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());
    final int charlieId = gav.getNodeId(charlie.getIdentity());
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.getVertices(bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).contains(charlieId);
    assertThat(gav.getVertices(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).contains(bobId);

    gav.drop();
  }

  @Test
  void incrementalDeleteEdge() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("inc-del-edge")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    // Delete the edge
    database.begin();
    alice.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "FOLLOWS").forEach(e -> e.delete());
    database.commit();

    // SYNCHRONOUS: overlay reflects deletion immediately
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isFalse();
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(0);
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(0);
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.BOTH, "FOLLOWS")).isEqualTo(0);

    gav.drop();
  }

  @Test
  void incrementalDeleteEdgeInDirection() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("inc-del-edge-in")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());

    // Before deletion: bob has an IN edge from alice
    assertThat(gav.isConnectedTo(bobId, aliceId, Vertex.DIRECTION.IN, "FOLLOWS")).isTrue();
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();

    // Delete the edge
    database.begin();
    alice.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "FOLLOWS").forEach(e -> e.delete());
    database.commit();

    // SYNCHRONOUS: overlay reflects deletion for IN direction
    assertThat(gav.isConnectedTo(bobId, aliceId, Vertex.DIRECTION.IN, "FOLLOWS")).isFalse();
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isFalse();
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(0);
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(0);

    gav.drop();
  }

  @Test
  void countEdgesAfterEdgeDeletionSynchronous() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("FOLLOWS", bob);
    alice.newEdge("FOLLOWS", charlie);
    bob.newEdge("FOLLOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("count-del-edge")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());
    final int charlieId = gav.getNodeId(charlie.getIdentity());

    // Before deletion
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(2);
    assertThat(gav.countEdges(charlieId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(2);

    // Delete one edge: alice -> bob
    database.begin();
    alice.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "FOLLOWS").forEach(e -> {
      if (e.getIn().equals(bob.getIdentity()))
        e.delete();
    });
    database.commit();

    // After deletion, countEdges must reflect the removal
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(0);
    assertThat(gav.countEdges(charlieId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(2);
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.BOTH, "FOLLOWS")).isEqualTo(1);

    gav.drop();
  }

  /**
   * Regression for #4512: the slow path of getNeighborsFromCSR (taken whenever an overlay is present)
   * must filter base CSR neighbours through the overlay's deleted-edge set. Otherwise getVertices(...)
   * returns ghost edges and disagrees with countEdges(...) on the same view after an edge delete.
   */
  @Test
  void getVerticesExcludesEdgesDeletedInOverlay() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("FOLLOWS", bob);
    alice.newEdge("FOLLOWS", charlie);
    bob.newEdge("FOLLOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("get-vertices-del-edge")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());
    final int charlieId = gav.getNodeId(charlie.getIdentity());

    // Before deletion: alice -> {bob, charlie}, charlie <- {alice, bob}
    assertThat(gav.getVertices(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).containsExactlyInAnyOrder(bobId, charlieId);
    assertThat(gav.getVertices(charlieId, Vertex.DIRECTION.IN, "FOLLOWS")).containsExactlyInAnyOrder(aliceId, bobId);

    // Delete one edge: alice -> bob. This activates the overlay (slow path of getNeighborsFromCSR).
    database.begin();
    alice.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "FOLLOWS").forEach(e -> {
      if (e.getIn().equals(bob.getIdentity()))
        e.delete();
    });
    database.commit();

    // OUT direction: bob must no longer appear among alice's out-neighbours.
    final int[] aliceOut = gav.getVertices(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS");
    assertThat(aliceOut).containsExactly(charlieId);
    assertThat(aliceOut).doesNotContain(bobId);
    // getVertices() and countEdges() must agree on the same view.
    assertThat((long) aliceOut.length).isEqualTo(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS"));

    // IN direction: alice must no longer appear among bob's in-neighbours.
    final int[] bobIn = gav.getVertices(bobId, Vertex.DIRECTION.IN, "FOLLOWS");
    assertThat(bobIn).isEmpty();
    assertThat((long) bobIn.length).isEqualTo(gav.countEdges(bobId, Vertex.DIRECTION.IN, "FOLLOWS"));

    // BOTH direction on alice: only the surviving alice -> charlie edge remains.
    final int[] aliceBoth = gav.getVertices(aliceId, Vertex.DIRECTION.BOTH, "FOLLOWS");
    assertThat(aliceBoth).containsExactly(charlieId);
    assertThat((long) aliceBoth.length).isEqualTo(gav.countEdges(aliceId, Vertex.DIRECTION.BOTH, "FOLLOWS"));

    // Untouched edges remain intact.
    assertThat(gav.getVertices(charlieId, Vertex.DIRECTION.IN, "FOLLOWS")).containsExactlyInAnyOrder(aliceId, bobId);
    assertThat(gav.getVertices(bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).containsExactly(charlieId);

    gav.drop();
  }

  /**
   * Regression for #6775: an edge added and then deleted within the same not-yet-compacted overlay
   * window (SYNCHRONOUS mode) must not surface as a live neighbour. The overlay's added-edge index used
   * to be append-only - an edge was never removed from {@code addedEdgesPerType} - so the phantom kept
   * being reported by {@code getNeighborIds}/{@code getVertices}/{@code isConnectedTo}, while
   * {@code countEdgesBetween} answered the same pair as deleted. The add is now withdrawn at merge time
   * instead, so every read path agrees. The base-CSR case is covered by
   * {@link #getVerticesExcludesEdgesDeletedInOverlay}; this covers the overlay-added path.
   */
  @Test
  void addedThenDeletedEdgeWithinOverlayWindowIsNotALiveNeighbour() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("add-then-del-edge")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());

    // Add the edge within the overlay window (no compaction in between).
    database.begin();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    // The freshly added edge is live in the overlay.
    assertThat(gav.getVertices(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).containsExactly(bobId);
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();

    // Delete it in a later transaction, still within the same uncompacted overlay window.
    database.begin();
    alice.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "FOLLOWS").forEach(e -> e.delete());
    database.commit();

    // The phantom edge must no longer be reported as a live neighbour.
    assertThat(gav.getNeighborIds(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEmpty();
    assertThat(gav.getVertices(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEmpty();
    assertThat(gav.getVertices(bobId, Vertex.DIRECTION.IN, "FOLLOWS")).isEmpty();
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isFalse();
    assertThat(gav.isConnectedTo(bobId, aliceId, Vertex.DIRECTION.IN, "FOLLOWS")).isFalse();
    // Counts must agree with the neighbour lists.
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(0);
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(0);
    // ...including the multiplicity, which no longer has to answer "unknown" (a negative value) for a
    // pair the overlay has touched: withdrawing the add leaves no deletion on record at all.
    assertThat(gav.countEdgesBetween(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isZero();
    assertThat(gav.countEdgesBetween(bobId, aliceId, Vertex.DIRECTION.IN, "FOLLOWS")).isZero();

    gav.drop();
  }

  /**
   * The shape issue #6775 was reported with: the edge is created AND deleted inside ONE transaction, so
   * both facts reach the overlay in a single {@code TxDelta}. It is the same bug, but it exercises the
   * within-one-delta ordering (adds are merged before deletes) rather than the across-windows one above.
   */
  @Test
  void edgeCreatedAndDeletedInTheSameTransactionIsNotALiveNeighbour() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("add-del-same-tx")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());

    // Carol is created in the same transaction too, so she is an OVERFLOW node: the edge's target is not
    // in the base mapping and there is no base CSR run for the pair to fall back on.
    database.begin();
    final MutableVertex carol = database.newVertex("Person").set("name", "Carol").save();
    alice.newEdge("FOLLOWS", carol).delete();
    database.commit();

    final int carolId = gav.getNodeId(carol.getIdentity());
    assertThat(carolId).isNotNegative();

    assertThat(gav.getNeighborIds(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEmpty();
    assertThat(gav.getVertices(carolId, Vertex.DIRECTION.IN, "FOLLOWS")).isEmpty();
    assertThat(gav.isConnectedTo(aliceId, carolId, Vertex.DIRECTION.OUT, "FOLLOWS")).isFalse();
    assertThat(gav.isConnectedTo(aliceId, carolId, Vertex.DIRECTION.BOTH, "FOLLOWS")).isFalse();
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isZero();
    assertThat(gav.countEdges(carolId, Vertex.DIRECTION.BOTH, "FOLLOWS")).isZero();
    assertThat(gav.countEdgesBetween(aliceId, carolId, Vertex.DIRECTION.OUT, "FOLLOWS")).isZero();

    gav.drop();
  }

  /**
   * #6775 meets #6769 on the overlay-added side: two PARALLEL edges added in the same overlay window,
   * only one of them deleted. The survivor must stay a live neighbour and the multiplicity must be 1 -
   * withdrawing the deleted add must not take its sibling with it, and must not mask the pair.
   * <p>
   * Also pins the interaction with a base edge on the same pair: the base occurrence is untouched by a
   * deletion that belongs to an overlay-added edge, which is precisely the budget the old pair-keyed
   * masking would have spent in the wrong place.
   */
  @Test
  void deletingOneOfSeveralOverlayAddedParallelEdgesLeavesTheOthersLive() {
    database.getSchema().createVertexType("Party");
    database.getSchema().createEdgeType("PAID");

    database.begin();
    final MutableVertex a = database.newVertex("Party").set("name", "A").save();
    final MutableVertex b = database.newVertex("Party").set("name", "B").save();
    a.newEdge("PAID", b, "seq", 0); // one edge in the BASE CSR
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("parallel-added-partial-delete")
        .withVertexTypes("Party")
        .withEdgeTypes("PAID")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(1);

    // Two more parallel edges, added within the overlay window.
    database.begin();
    a.newEdge("PAID", b, "seq", 1);
    a.newEdge("PAID", b, "seq", 2);
    database.commit();

    assertThat(gav.getNeighborIds(idA, Vertex.DIRECTION.OUT, "PAID")).containsExactly(idB, idB, idB);
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(3);

    // Delete exactly one of the two overlay-added edges, still within the same window.
    database.begin();
    for (final var edge : a.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "PAID"))
      if (Integer.valueOf(1).equals(edge.get("seq"))) {
        edge.delete();
        break;
      }
    database.commit();

    // The base edge and the surviving added edge are both still live, and every read path agrees.
    assertThat(gav.getNeighborIds(idA, Vertex.DIRECTION.OUT, "PAID")).containsExactly(idB, idB);
    assertThat(gav.getVertices(idB, Vertex.DIRECTION.IN, "PAID")).containsExactly(idA, idA);
    assertThat(gav.isConnectedTo(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isTrue();
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(2);
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(2);

    // Deleting the BASE edge as well leaves only the surviving added edge.
    database.begin();
    for (final var edge : a.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "PAID"))
      if (Integer.valueOf(0).equals(edge.get("seq"))) {
        edge.delete();
        break;
      }
    database.commit();

    assertThat(gav.getNeighborIds(idA, Vertex.DIRECTION.OUT, "PAID")).containsExactly(idB);
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(1);
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(1);

    gav.drop();
  }

  @Test
  void incrementalDeleteVertex() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("inc-del-vertex")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(2);

    // Delete bob (cascade deletes edge too)
    database.begin();
    bob.getIdentity().asVertex().delete();
    database.commit();

    // SYNCHRONOUS: overlay reflects deletion immediately
    assertThat(gav.getNodeCount()).isEqualTo(1);

    gav.drop();
  }

  @Test
  void incrementalNewVertexProperties() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("inc-new-props")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    // Add new vertex with properties via incremental update
    database.begin();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    database.commit();

    // SYNCHRONOUS: overlay reflects new vertex immediately
    final int bobId = gav.getNodeId(bob.getIdentity());
    assertThat(bobId).isGreaterThanOrEqualTo(0);

    // Property of overflow node should be accessible
    assertThat(gav.getProperty(bobId, "name")).isEqualTo("Bob");

    gav.drop();
  }

  // --- Delta correctness and compaction tests ---

  @Test
  void deltaEdgeCorrectnessAfterCommit() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("LIKES");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("FOLLOWS", bob);
    bob.newEdge("FOLLOWS", charlie);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("delta-correctness")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS", "LIKES")
        .withProperties("name")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());
    final int charlieId = gav.getNodeId(charlie.getIdentity());

    assertThat(gav.getEdgeCount()).isEqualTo(2);
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(gav.isConnectedTo(bobId, charlieId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(gav.isConnectedTo(aliceId, charlieId, Vertex.DIRECTION.OUT, "FOLLOWS")).isFalse();

    // Add edges of different type + new vertex in single transaction
    database.begin();
    final MutableVertex dave = database.newVertex("Person").set("name", "Dave").save();
    alice.getIdentity().asVertex().modify().newEdge("LIKES", charlie);
    charlie.getIdentity().asVertex().modify().newEdge("FOLLOWS", dave);
    database.commit();

    // Delta should correctly reflect multi-type additions
    assertThat(gav.getNodeCount()).isEqualTo(4);
    assertThat(gav.getEdgeCount()).isEqualTo(4);

    final int daveId = gav.getNodeId(dave.getIdentity());
    assertThat(gav.isConnectedTo(aliceId, charlieId, Vertex.DIRECTION.OUT, "LIKES")).isTrue();
    assertThat(gav.isConnectedTo(charlieId, daveId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();

    // Verify reverse direction
    assertThat(gav.countEdges(charlieId, Vertex.DIRECTION.IN, "LIKES")).isEqualTo(1);
    assertThat(gav.countEdges(daveId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(1);

    gav.drop();
  }

  @Test
  void deltaPropertyUpdatesInColumnarStore() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").set("age", 30).set("score", 100.0).save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").set("age", 25).set("score", 85.5).save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("delta-props")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name", "age", "score")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());

    // Verify initial values
    assertThat(gav.getProperty(aliceId, "age")).isEqualTo(30);
    assertThat(gav.getProperty(bobId, "score")).isEqualTo(85.5);

    // Update multiple properties in a single transaction
    database.begin();
    alice.getIdentity().asVertex().modify().set("age", 31).set("score", 105.0).save();
    bob.getIdentity().asVertex().modify().set("name", "Robert").save();
    database.commit();

    // All updates should be reflected in the overlay immediately
    assertThat(gav.getProperty(aliceId, "age")).isEqualTo(31);
    assertThat(gav.getProperty(aliceId, "score")).isEqualTo(105.0);
    assertThat(gav.getProperty(aliceId, "name")).isEqualTo("Alice"); // unchanged
    assertThat(gav.getProperty(bobId, "name")).isEqualTo("Robert");
    assertThat(gav.getProperty(bobId, "age")).isEqualTo(25); // unchanged

    // Second transaction: update again
    database.begin();
    alice.getIdentity().asVertex().modify().set("age", 32).save();
    database.commit();

    // Latest value should be visible
    assertThat(gav.getProperty(aliceId, "age")).isEqualTo(32);

    gav.drop();
  }

  @Test
  void compactionTriggersFullRebuild() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    // Set a very low compaction threshold to trigger compaction quickly
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("compaction-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .withCompactionThreshold(5)
        .build();

    assertThat(gav.getCompactionThreshold()).isEqualTo(5);
    assertThat(gav.getNodeCount()).isEqualTo(1);

    // Add enough edges to exceed the compaction threshold (5)
    // This should trigger a full rebuild after the threshold is exceeded
    database.begin();
    MutableVertex prev = alice;
    for (int i = 0; i < 8; i++) {
      final MutableVertex next = database.newVertex("Person").set("name", "P" + i).save();
      prev.getIdentity().asVertex().modify().newEdge("FOLLOWS", next);
      prev = next;
    }
    database.commit();

    // After compaction/rebuild, the view should still be correct
    // Wait a bit for async compaction to complete
    gav.awaitReady(10, TimeUnit.SECONDS);

    assertThat(gav.getNodeCount()).isEqualTo(9);
    assertThat(gav.getEdgeCount()).isEqualTo(8);

    // Verify the chain is intact
    final int aliceId = gav.getNodeId(alice.getIdentity());
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);

    gav.drop();
  }

  @Test
  void compactionThresholdViaDDL() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    // Create GAV with compaction threshold via SQL DDL
    database.command("sql", """
        CREATE GRAPH ANALYTICAL VIEW compThresholdTest \
        VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) UPDATE MODE SYNCHRONOUS COMPACTION THRESHOLD 500""");

    // Verify persisted definition contains the threshold
    final JSONObject allGavs = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(allGavs).isNotNull();
    assertThat(allGavs.has("compThresholdTest")).isTrue();
    assertThat(allGavs.getJSONObject("compThresholdTest").getInt("compactionThreshold", -1)).isEqualTo(500);

    // Verify the live view has the threshold
    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "compThresholdTest");
    assertThat(liveView).isNotNull();
    liveView.awaitReady(10, TimeUnit.SECONDS);
    assertThat(liveView.getCompactionThreshold()).isEqualTo(500);

    // ALTER the compaction threshold
    database.command("sql", "ALTER GRAPH ANALYTICAL VIEW compThresholdTest COMPACTION THRESHOLD 2000");

    // Verify persisted definition is updated
    final JSONObject updatedGavs = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(updatedGavs.getJSONObject("compThresholdTest").getInt("compactionThreshold", -1)).isEqualTo(2000);

    // Verify live view is updated
    assertThat(liveView.getCompactionThreshold()).isEqualTo(2000);

    liveView.drop();
  }

  // --- STALE status tests ---

  @Test
  void staleStatusOnNonAutoUpdateGAV() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    // Build without autoUpdate
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("stale-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.isStale()).isFalse();
    assertThat(gav.getNodeCount()).isEqualTo(1);

    // Modify the graph — GAV should become STALE
    database.begin();
    database.newVertex("Person").set("name", "Bob").save();
    database.commit();

    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.STALE);
    assertThat(gav.isStale()).isTrue();
    // Data is still accessible (stale but usable)
    assertThat(gav.getNodeCount()).isEqualTo(1); // still reflects old state

    // Rebuild to clear stale status
    gav.build();
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.isStale()).isFalse();
    assertThat(gav.getNodeCount()).isEqualTo(2); // now reflects new state

    gav.drop();
  }

  @Test
  void staleNotTriggeredForUnrelatedTypes() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createVertexType("Product");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    // GAV only covers Person/FOLLOWS
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("stale-unrelated")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();

    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);

    // Modify an unrelated type — GAV should NOT become stale
    database.begin();
    database.newVertex("Product").set("name", "Widget").save();
    database.commit();

    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.isStale()).isFalse();

    gav.drop();
  }

  @Test
  void alterGraphAnalyticalViewUpdateMode() {
    database.getSchema().createVertexType("Device");
    database.getSchema().createEdgeType("CONNECTS");
    database.begin();
    database.newVertex("Device").set("name", "D1").save();
    database.commit();

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW deviceNet VERTEX TYPES (Device) EDGE TYPES (CONNECTS) UPDATE MODE OFF");

    final var extension = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(extension.getJSONObject("deviceNet").getString("updateMode")).isEqualTo("OFF");

    database.command("sql", "ALTER GRAPH ANALYTICAL VIEW deviceNet UPDATE MODE SYNCHRONOUS");

    final var updatedExtension = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(updatedExtension.getJSONObject("deviceNet").getString("updateMode")).isEqualTo("SYNCHRONOUS");

    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "deviceNet");
    assertThat(liveView).isNotNull();
    assertThat(liveView.getUpdateMode()).isEqualTo(GraphAnalyticalView.UpdateMode.SYNCHRONOUS);

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW deviceNet");
  }

  @Test
  void rebuildGraphAnalyticalView() {
    database.getSchema().createVertexType("Machine");
    database.getSchema().createEdgeType("POWERS");
    database.begin();
    final MutableVertex m1 = database.newVertex("Machine").set("name", "M1").save();
    final MutableVertex m2 = database.newVertex("Machine").set("name", "M2").save();
    m1.newEdge("POWERS", m2);
    database.commit();

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW machineNet VERTEX TYPES (Machine) EDGE TYPES (POWERS)");

    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "machineNet");
    assertThat(liveView).isNotNull();
    liveView.awaitReady(10, TimeUnit.SECONDS);
    assertThat(liveView.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);

    // Add more data
    database.begin();
    final MutableVertex m3 = database.newVertex("Machine").set("name", "M3").save();
    m2.asVertex().modify().newEdge("POWERS", m3);
    database.commit();

    // Rebuild via SQL
    final ResultSet rs = database.command("sql", "REBUILD GRAPH ANALYTICAL VIEW machineNet");
    assertThat(rs.hasNext()).isTrue();
    final var result = rs.next();
    assertThat((String) result.getProperty("operation")).isEqualTo("rebuild graph analytical view");
    assertThat((String) result.getProperty("name")).isEqualTo("machineNet");

    assertThat(liveView.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW machineNet");
  }

  // --- Regression tests for PR review findings ---

  @Test
  void concurrentApplyDeltaNoLostUpdates() throws Exception {
    // Each thread gets its own vertex type to avoid page contention entirely.
    // This isolates the test to exercise concurrent applyDelta, not CME retry behavior.
    final int threadCount = 4;
    final int edgesPerThread = 20;

    final String[] vTypes = new String[threadCount];
    final String[] eTypes = new String[threadCount];
    for (int t = 0; t < threadCount; t++) {
      vTypes[t] = "V" + t;
      eTypes[t] = "LINK" + t;
      database.getSchema().createVertexType(vTypes[t]);
      database.getSchema().createEdgeType(eTypes[t]);
    }

    // Build SYNCHRONOUS GAV covering all types
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes(vTypes)
        .withEdgeTypes(eTypes)
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(0);

    // Each thread creates vertices in its own type (separate pages, no CME).
    // Concurrent applyDelta calls all merge into the same overlay.
    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
    final AtomicInteger errors = new AtomicInteger(0);

    final Thread[] threads = new Thread[threadCount];
    for (int t = 0; t < threadCount; t++) {
      final int threadIdx = t;
      threads[t] = new Thread(() -> {
        try {
          barrier.await(5, TimeUnit.SECONDS);
          for (int i = 0; i < edgesPerThread; i++) {
            database.begin();
            final MutableVertex src = database.newVertex("V" + threadIdx)
                .set("name", "src_" + threadIdx + "_" + i).save();
            final MutableVertex tgt = database.newVertex("V" + threadIdx)
                .set("name", "tgt_" + threadIdx + "_" + i).save();
            src.newEdge("LINK" + threadIdx, tgt);
            database.commit();
          }
        } catch (final Exception e) {
          e.printStackTrace();
          errors.incrementAndGet();
        }
      });
      threads[t].start();
    }

    for (final Thread thread : threads)
      thread.join(30_000);

    assertThat(errors.get()).as("Thread errors").isEqualTo(0);

    // Every thread committed exactly edgesPerThread edges — none lost
    final int expectedVertices = threadCount * edgesPerThread * 2; // src + tgt per edge
    final int expectedEdges = threadCount * edgesPerThread;
    assertThat(gav.getNodeCount()).isEqualTo(expectedVertices);
    assertThat(gav.getEdgeCount()).isEqualTo(expectedEdges);

    gav.drop();
  }

  @Test
  void gavExpandAllWithStaleVertex() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    alice.newEdge("KNOWS", charlie);
    database.commit();

    // Build GAV — all 3 vertices are in the CSR
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("staleTest")
        .withEdgeTypes("KNOWS")
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(3);

    // Delete Bob in OLTP (but GAV is NOT rebuilt — CSR is now stale)
    database.begin();
    database.deleteRecord(bob.getIdentity().asVertex());
    database.commit();

    // Cypher query via GAVExpandAll should skip the stale vertex, not throw NPE/RecordNotFound
    final ResultSet rs = database.command("cypher",
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.name = 'Alice' RETURN b.name AS target ORDER BY target");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext())
      results.add(rs.next().getProperty("target"));
    rs.close();

    // Only Charlie should be returned — Bob was deleted
    assertThat(results).containsExactly("Charlie");

    gav.drop();
  }

  @Test
  void neighborViewBoundaryLastNode() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK");

    // Create a chain: N0 -> N1 -> N2 -> N3 (last node has edges only inbound)
    database.begin();
    final MutableVertex n0 = database.newVertex("Node").set("idx", 0).save();
    final MutableVertex n1 = database.newVertex("Node").set("idx", 1).save();
    final MutableVertex n2 = database.newVertex("Node").set("idx", 2).save();
    final MutableVertex n3 = database.newVertex("Node").set("idx", 3).save();
    n0.newEdge("LINK", n1);
    n1.newEdge("LINK", n2);
    n2.newEdge("LINK", n3);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Node" }, new String[] { "LINK" });

    final int nodeCount = gav.getNodeCount();
    assertThat(nodeCount).isEqualTo(4);

    // Test NeighborView for OUT direction — last node should have degree 0
    final NeighborView outView = gav.getNeighborView(Vertex.DIRECTION.OUT, "LINK");
    assertThat(outView).isNotNull();
    assertThat(outView.nodeCount()).isEqualTo(nodeCount);

    // Verify degree() works for every node including the last one (offsets[nodeCount] must be in bounds)
    int totalOutDegree = 0;
    for (int i = 0; i < nodeCount; i++) {
      final int deg = outView.degree(i);
      assertThat(deg).isGreaterThanOrEqualTo(0);
      totalOutDegree += deg;
      // Verify offset/offsetEnd are consistent
      assertThat(outView.offsetEnd(i) - outView.offset(i)).isEqualTo(deg);
    }
    assertThat(totalOutDegree).isEqualTo(3); // 3 edges total

    // Test NeighborView for IN direction — first node should have degree 0
    final NeighborView inView = gav.getNeighborView(Vertex.DIRECTION.IN, "LINK");
    assertThat(inView).isNotNull();

    int totalInDegree = 0;
    for (int i = 0; i < nodeCount; i++) {
      final int deg = inView.degree(i);
      assertThat(deg).isGreaterThanOrEqualTo(0);
      totalInDegree += deg;
      assertThat(inView.offsetEnd(i) - inView.offset(i)).isEqualTo(deg);
    }
    assertThat(totalInDegree).isEqualTo(3);

    // Test BOTH direction — verify merged view handles last node correctly
    final NeighborView bothView = gav.getNeighborView(Vertex.DIRECTION.BOTH, "LINK");
    assertThat(bothView).isNotNull();
    assertThat(bothView.nodeCount()).isEqualTo(nodeCount);

    // Last node: 0 out + 1 in = degree 1 in BOTH
    final int lastNodeId = gav.getNodeId(n3.getIdentity());
    assertThat(bothView.degree(lastNodeId)).isEqualTo(1);
    // First node: 1 out + 0 in = degree 1 in BOTH
    final int firstNodeId = gav.getNodeId(n0.getIdentity());
    assertThat(bothView.degree(firstNodeId)).isEqualTo(1);

    // Verify edge count for the merged BOTH view
    assertThat(bothView.edgeCount()).isEqualTo(6); // 3 out + 3 in
  }

  @Test
  void csrVertexIterableSkipsDeletedNodes() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    alice.newEdge("KNOWS", charlie);
    database.commit();

    // Build GAV — all 3 vertices in CSR
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("csrIterTest")
        .withEdgeTypes("KNOWS")
        .build();

    // Delete Bob in OLTP without rebuilding GAV — CSR is stale
    database.begin();
    database.deleteRecord(bob.getIdentity().asVertex());
    database.commit();

    // SQL out() function uses CSRVertexIterable — should skip deleted vertex, not throw NPE
    final ResultSet rs = database.query("sql",
        "SELECT out('KNOWS').name AS targets FROM " + alice.getIdentity());
    assertThat(rs.hasNext()).isTrue();
    final var targets = (List<?>) rs.next().getProperty("targets");
    // Bob is deleted — only Charlie should appear
    assertThat(targets).hasSize(1);
    assertThat(targets.get(0).toString()).isEqualTo("Charlie");
    rs.close();

    gav.drop();
  }

  @Test
  void alterPersistsBeforeUpdatingLiveView() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    database.newVertex("Person").set("name", "A").save();
    database.commit();

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW alterOrderTest VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) UPDATE MODE OFF");

    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "alterOrderTest");
    assertThat(liveView).isNotNull();
    assertThat(liveView.getUpdateMode()).isEqualTo(GraphAnalyticalView.UpdateMode.OFF);

    // Alter to SYNCHRONOUS
    database.command("sql", "ALTER GRAPH ANALYTICAL VIEW alterOrderTest UPDATE MODE SYNCHRONOUS");

    // Both schema and live view should be consistent
    final var ext = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(ext.getJSONObject("alterOrderTest").getString("updateMode")).isEqualTo("SYNCHRONOUS");
    assertThat(liveView.getUpdateMode()).isEqualTo(GraphAnalyticalView.UpdateMode.SYNCHRONOUS);

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW alterOrderTest");
  }

  @Test
  void dropCleansUpOrphanedTraversalProvider() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    // Create via builder and register as traversal provider
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("orphanTest")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .build();
    gav.awaitReady(10, TimeUnit.SECONDS);

    // Verify provider is registered
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNotNull();

    // Remove from the in-memory registry so the DROP goes through the else branch
    GraphAnalyticalViewRegistry.unregister(database, "orphanTest");
    assertThat(GraphAnalyticalViewRegistry.get(database, "orphanTest")).isNull();

    // The traversal provider should still be registered at this point
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNotNull();

    // DROP should clean up both schema AND the orphaned traversal provider
    database.command("sql", "DROP GRAPH ANALYTICAL VIEW orphanTest");

    // Traversal provider must be unregistered
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNull();

    // Schema must be clean
    final var ext = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(ext == null || !ext.has("orphanTest")).isTrue();
  }

  // --- Bug 16: COMPACTION THRESHOLD validation ---

  @Test
  void compactionThresholdNegativeRejected() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    assertThatThrownBy(() ->
        database.command("sql", """
            CREATE GRAPH ANALYTICAL VIEW negThresh \
            VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) COMPACTION THRESHOLD -5"""))
        .hasMessageContaining("COMPACTION THRESHOLD");
  }

  @Test
  void compactionThresholdOneRejected() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    assertThatThrownBy(() ->
        database.command("sql", """
            CREATE GRAPH ANALYTICAL VIEW oneThresh \
            VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) COMPACTION THRESHOLD 1"""))
        .hasMessageContaining("COMPACTION THRESHOLD");
  }

  @Test
  void compactionThresholdZeroDisablesCompaction() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    database.command("sql", """
        CREATE GRAPH ANALYTICAL VIEW zeroThresh \
        VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) UPDATE MODE SYNCHRONOUS COMPACTION THRESHOLD 0""");

    final JSONObject allGavs = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(allGavs).isNotNull();
    assertThat(allGavs.getJSONObject("zeroThresh").getInt("compactionThreshold", -1)).isEqualTo(0);

    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "zeroThresh");
    assertThat(liveView).isNotNull();
    liveView.awaitReady(10, TimeUnit.SECONDS);
    assertThat(liveView.getCompactionThreshold()).isEqualTo(0);

    liveView.shutdown();
  }

  @Test
  void alterCompactionThresholdToZero() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    database.command("sql", """
        CREATE GRAPH ANALYTICAL VIEW alterZero \
        VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) UPDATE MODE SYNCHRONOUS COMPACTION THRESHOLD 500""");

    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "alterZero");
    assertThat(liveView).isNotNull();
    liveView.awaitReady(10, TimeUnit.SECONDS);
    assertThat(liveView.getCompactionThreshold()).isEqualTo(500);

    // ALTER to 0 to disable compaction
    database.command("sql", "ALTER GRAPH ANALYTICAL VIEW alterZero COMPACTION THRESHOLD 0");

    assertThat(liveView.getCompactionThreshold()).isEqualTo(0);
    final JSONObject updatedGavs = database.getSchema().getExtension("graphAnalyticalViews");
    assertThat(updatedGavs.getJSONObject("alterZero").getInt("compactionThreshold", -1)).isEqualTo(0);

    liveView.shutdown();
  }

  @Test
  void alterCompactionThresholdOneRejected() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    database.command("sql", """
        CREATE GRAPH ANALYTICAL VIEW alterOneThresh \
        VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) UPDATE MODE SYNCHRONOUS COMPACTION THRESHOLD 500""");

    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "alterOneThresh");
    assertThat(liveView).isNotNull();
    liveView.awaitReady(10, TimeUnit.SECONDS);

    assertThatThrownBy(() ->
        database.command("sql", "ALTER GRAPH ANALYTICAL VIEW alterOneThresh COMPACTION THRESHOLD 1"))
        .hasMessageContaining("COMPACTION THRESHOLD");

    // Value should remain unchanged
    assertThat(liveView.getCompactionThreshold()).isEqualTo(500);

    liveView.shutdown();
  }

  // --- Bug 17: UpdateMode.valueOf() throws IllegalArgumentException for invalid mode strings ---

  @Test
  void createWithInvalidUpdateModeThrowsCommandExecutionException() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    assertThatThrownBy(() ->
        database.command("sql", """
            CREATE GRAPH ANALYTICAL VIEW invalidMode \
            VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) UPDATE MODE BANANA"""))
        // the caller's value, so a client error (HTTP 400), and still a CommandExecutionException (issue #15032)
        .isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining("Unknown update mode")
        .hasMessageContaining("BANANA");
  }

  @Test
  void alterWithInvalidUpdateModeThrowsCommandExecutionException() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    database.command("sql", """
        CREATE GRAPH ANALYTICAL VIEW modeTest \
        VERTEX TYPES (Person) EDGE TYPES (FOLLOWS) UPDATE MODE OFF""");

    final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, "modeTest");
    assertThat(liveView).isNotNull();
    liveView.awaitReady(10, TimeUnit.SECONDS);

    assertThatThrownBy(() ->
        database.command("sql", "ALTER GRAPH ANALYTICAL VIEW modeTest UPDATE MODE INVALID"))
        // the caller's value, so a client error (HTTP 400), and still a CommandExecutionException (issue #15032)
        .isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining("Unknown update mode")
        .hasMessageContaining("INVALID");

    // Original mode should remain unchanged
    assertThat(liveView.getUpdateMode()).isEqualTo(GraphAnalyticalView.UpdateMode.OFF);

    liveView.shutdown();
  }

  // --- Bug 18: buildAsync() failure silently marks view READY with no error surface ---

  @Test
  void awaitReadyReturnsFalseOnBuildFailure() {
    // Create a view that references a non-existent vertex type to force build failure
    final GraphAnalyticalView view = GraphAnalyticalView.builder(database)
        .withName("failView")
        .withVertexTypes("NonExistentType")
        .withEdgeTypes("AlsoNonExistent")
        .buildAsync();

    // awaitReady should return false since the build will fail
    final boolean ready = view.awaitReady(10, TimeUnit.SECONDS);
    assertThat(ready).isFalse();

    // Status should NOT be READY
    assertThat(view.getStatus()).isNotEqualTo(GraphAnalyticalView.Status.READY);

    // Build error should be surfaced
    assertThat(view.getBuildError()).isNotNull();

    view.shutdown();
  }

  // --- Bug 21: SYNCHRONOUS mode with mixed additions and deletions ---

  @Test
  void countEdgesWithMixedAdditionsAndDeletionsSynchronous() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("BLOCKS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("FOLLOWS", bob);
    alice.newEdge("FOLLOWS", charlie);
    bob.newEdge("FOLLOWS", charlie);
    alice.newEdge("BLOCKS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("mixed-delta")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS", "BLOCKS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());
    final int charlieId = gav.getNodeId(charlie.getIdentity());

    // Before any changes — verify baseline
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(2);
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "BLOCKS")).isEqualTo(1);
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(1);
    assertThat(gav.countEdges(charlieId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(2);

    // Transaction 1: delete Alice->Bob FOLLOWS, add Bob->Alice FOLLOWS
    database.begin();
    alice.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "FOLLOWS").forEach(e -> {
      if (e.getIn().equals(bob.getIdentity()))
        e.delete();
    });
    bob.getIdentity().asVertex().modify().newEdge("FOLLOWS", alice.getIdentity().asVertex());
    database.commit();

    // Alice: OUT FOLLOWS went from 2 to 1 (deleted Alice->Bob, kept Alice->Charlie)
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);
    // Alice: IN FOLLOWS is now 1 (new Bob->Alice)
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(1);
    // Alice: BOTH FOLLOWS = 1 OUT + 1 IN = 2
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.BOTH, "FOLLOWS")).isEqualTo(2);
    // Bob: IN FOLLOWS went from 1 to 0 (deleted Alice->Bob)
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(0);
    // Bob: OUT FOLLOWS went from 1 to 2 (kept Bob->Charlie, added Bob->Alice)
    assertThat(gav.countEdges(bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(2);
    // BLOCKS edge is unaffected
    assertThat(gav.countEdges(aliceId, Vertex.DIRECTION.OUT, "BLOCKS")).isEqualTo(1);
    // Charlie: IN FOLLOWS unchanged at 2 (Alice->Charlie, Bob->Charlie)
    assertThat(gav.countEdges(charlieId, Vertex.DIRECTION.IN, "FOLLOWS")).isEqualTo(2);

    gav.drop();
  }

  // --- Bug 22: compaction actually triggers and clears overlay ---

  @Test
  void compactionClearsOverlay() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex root = database.newVertex("Person").set("name", "Root").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("compact-overlay")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .withCompactionThreshold(3)
        .build();

    // Record the initial build timestamp for comparison after compaction
    final long initialBuildTimestamp = gav.getBuildTimestamp();

    // Add 5 edges in a single transaction — exceeds threshold of 3, should trigger compaction
    database.begin();
    MutableVertex prev = root;
    for (int i = 0; i < 5; i++) {
      final MutableVertex next = database.newVertex("Person").set("name", "P" + i).save();
      prev.getIdentity().asVertex().modify().newEdge("FOLLOWS", next);
      prev = next;
    }
    database.commit();

    // Wait for async compaction to complete (compaction runs in background, no latch to await)
    final long deadline = System.currentTimeMillis() + 10_000;
    while ((Boolean) gav.getStats().get("overlayActive") && System.currentTimeMillis() < deadline) {
      try {
        Thread.sleep(50);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }

    // After compaction: overlay should be cleared (fresh CSR rebuilt), all data in base CSR
    assertThat((Boolean) gav.getStats().get("overlayActive")).isFalse();
    assertThat(gav.getNodeCount()).isEqualTo(6);
    assertThat(gav.getEdgeCount()).isEqualTo(5);

    // Build timestamp should have changed, proving a rebuild happened
    assertThat(gav.getBuildTimestamp()).isGreaterThanOrEqualTo(initialBuildTimestamp);

    gav.drop();
  }

  @Test
  void deletedOverflowVertexNotDangling() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    // Build GAV with initial data
    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("del-overflow")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withProperties("name")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(1);

    // Add an overflow vertex (not in base CSR)
    database.begin();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    database.commit();

    assertThat(gav.getNodeCount()).isEqualTo(2);
    final int bobId = gav.getNodeId(bob.getIdentity());
    assertThat(bobId).isGreaterThanOrEqualTo(0);

    // Delete the overflow vertex
    database.begin();
    bob.getIdentity().asVertex().delete();
    database.commit();

    // Node count must reflect deletion
    assertThat(gav.getNodeCount()).isEqualTo(1);

    // Deleted overflow vertex should not be resolvable
    assertThat(gav.getNodeId(bob.getIdentity())).isEqualTo(-1);

    // getRID for the stale ID should return null (not the deleted vertex's RID)
    assertThat(gav.getRID(bobId)).isNull();

    gav.drop();
  }

  @Test
  void useWhenStaleFalseExcludesFromQueryPlanner() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    // Build with useWhenStale=false and OFF update mode (goes STALE on commit)
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("stale-test")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUseWhenStale(false)
        .build();

    assertThat(gav.isReady()).isTrue();
    assertThat(gav.isStale()).isFalse();

    // Commit a change — OFF mode marks the view as STALE
    database.begin();
    database.newVertex("Person").set("name", "Bob").save();
    database.commit();

    assertThat(gav.isStale()).isTrue();

    // With useWhenStale=false, isReady() should return false for STALE status
    assertThat(gav.isReady()).isFalse();

    // Query planner should NOT find this provider when stale
    assertThat(GraphTraversalProviderRegistry.findProvider(database, new String[] { "FOLLOWS" })).isNull();

    // Toggle to true — query planner should find it again
    gav.setUseWhenStale(true);
    assertThat(gav.isReady()).isTrue();
    assertThat(GraphTraversalProviderRegistry.findProvider(database, new String[] { "FOLLOWS" })).isNotNull();

    gav.drop();
  }

  // ── Robustness tests ────────────────────────────────────────────────────

  @Test
  void staleGAVReturnsDeterministicApproximateResults() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    // Build initial graph: Alice -> Bob
    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    // Build GAV in OFF mode (no auto-update) with useWhenStale=true
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("stale-approx")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF)
        .withUseWhenStale(true)
        .build();

    final int aliceId = gav.getNodeId(alice.getIdentity());
    final int bobId = gav.getNodeId(bob.getIdentity());
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();

    // Mutate the graph: add Charlie, edge Alice -> Charlie, delete edge Alice -> Bob
    database.begin();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.getIdentity().asVertex().newEdge("FOLLOWS", charlie);
    alice.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "FOLLOWS").forEach(e -> {
      if (e.getIn().equals(bob.getIdentity()))
        e.delete();
    });
    database.commit();

    // GAV should be STALE but still ready (useWhenStale=true)
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.STALE);
    assertThat(gav.isReady()).isTrue();

    // Stale results must be deterministic: they reflect the OLD snapshot, not a mix
    // The stale GAV should still see 2 nodes (Alice, Bob) — not Charlie
    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);
    // Alice -> Bob should still appear connected in the stale view
    assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    // Charlie should not be in the stale view
    assertThat(gav.getNodeId(charlie.getIdentity())).isEqualTo(-1);

    // Query multiple times to verify determinism — results must be stable
    for (int i = 0; i < 10; i++) {
      assertThat(gav.getNodeCount()).isEqualTo(2);
      assertThat(gav.getEdgeCount()).isEqualTo(1);
      assertThat(gav.isConnectedTo(aliceId, bobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    }

    // Verify the query planner can find the stale provider
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNotNull();

    // Rebuild and verify the new state is correct
    gav.build();
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.getNodeCount()).isEqualTo(3);
    assertThat(gav.getEdgeCount()).isEqualTo(1);
    // Re-fetch IDs after rebuild (BFS reordering may assign different dense IDs)
    final int newAliceId = gav.getNodeId(alice.getIdentity());
    final int newBobId = gav.getNodeId(bob.getIdentity());
    final int charlieId = gav.getNodeId(charlie.getIdentity());
    assertThat(charlieId).isGreaterThanOrEqualTo(0);
    assertThat(gav.isConnectedTo(newAliceId, charlieId, Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(gav.isConnectedTo(newAliceId, newBobId, Vertex.DIRECTION.OUT, "FOLLOWS")).isFalse();

    gav.drop();
  }

  @Test
  void concurrentWriteAndReadUnderSynchronousOverlay() throws Exception {
    // Each writer gets its own vertex/edge type to avoid page contention.
    // This isolates the test to exercise concurrent overlay merges + reads.
    final int writerCount = 2;
    final int edgesPerWriter = 30;
    final int readerIterations = 200;

    final String[] vTypes = new String[writerCount];
    final String[] eTypes = new String[writerCount];
    for (int t = 0; t < writerCount; t++) {
      vTypes[t] = "W" + t;
      eTypes[t] = "LINK" + t;
      database.getSchema().createVertexType(vTypes[t]);
      database.getSchema().createEdgeType(eTypes[t]);
    }

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("concurrent-rw")
        .withVertexTypes(vTypes)
        .withEdgeTypes(eTypes)
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(0);

    final CyclicBarrier barrier = new CyclicBarrier(writerCount + 1);
    final AtomicInteger errors = new AtomicInteger(0);

    // Writer threads: each creates vertices/edges in its own type
    final Thread[] writers = new Thread[writerCount];
    for (int t = 0; t < writerCount; t++) {
      final int threadIdx = t;
      writers[t] = new Thread(() -> {
        try {
          barrier.await(5, TimeUnit.SECONDS);
          for (int i = 0; i < edgesPerWriter; i++) {
            database.begin();
            final MutableVertex src = database.newVertex("W" + threadIdx)
                .set("name", "src_" + threadIdx + "_" + i).save();
            final MutableVertex tgt = database.newVertex("W" + threadIdx)
                .set("name", "tgt_" + threadIdx + "_" + i).save();
            src.newEdge("LINK" + threadIdx, tgt);
            database.commit();
          }
        } catch (final Exception e) {
          e.printStackTrace();
          errors.incrementAndGet();
        }
      });
      writers[t].start();
    }

    // Reader thread: continuously query GAV and verify overlay consistency.
    // getNodeCount() and getEdgeCount() are separate snapshot reads, so we verify
    // weaker but sufficient invariants: counts are non-negative and non-decreasing.
    final Thread reader = new Thread(() -> {
      try {
        barrier.await(5, TimeUnit.SECONDS);
        int prevNodeCount = 0;
        int prevEdgeCount = 0;
        for (int i = 0; i < readerIterations; i++) {
          final int nodeCount = gav.getNodeCount();
          final int edgeCount = gav.getEdgeCount();

          assertThat(nodeCount).as("nodeCount iteration " + i).isGreaterThanOrEqualTo(0);
          assertThat(edgeCount).as("edgeCount iteration " + i).isGreaterThanOrEqualTo(0);

          // Monotonicity: counts never decrease under SYNCHRONOUS mode
          assertThat(nodeCount).as("nodeCount monotonic at iteration " + i)
              .isGreaterThanOrEqualTo(prevNodeCount);
          assertThat(edgeCount).as("edgeCount monotonic at iteration " + i)
              .isGreaterThanOrEqualTo(prevEdgeCount);

          prevNodeCount = nodeCount;
          prevEdgeCount = edgeCount;
        }
      } catch (final Exception e) {
        e.printStackTrace();
        errors.incrementAndGet();
      }
    });
    reader.start();

    for (final Thread w : writers)
      w.join(30_000);
    reader.join(30_000);

    assertThat(errors.get()).as("Thread errors").isEqualTo(0);

    // Final state: all edges committed
    final int expectedEdges = writerCount * edgesPerWriter;
    final int expectedNodes = 2 * expectedEdges; // 2 vertices per edge
    assertThat(gav.getNodeCount()).isEqualTo(expectedNodes);
    assertThat(gav.getEdgeCount()).isEqualTo(expectedEdges);

    gav.drop();
  }

  @Test
  void droppedGAVQueriesFailGracefully() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("drop-graceful")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    // Verify the GAV is working and query planner finds it
    assertThat(gav.isReady()).isTrue();
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNotNull();

    // Simulate what happens when a plan captures a provider reference, then the GAV is dropped.
    // Save a direct reference to the provider (as the optimizer would at plan-build time).
    final var capturedProvider = GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS");
    assertThat(capturedProvider).isNotNull();

    final int aliceId = capturedProvider.getNodeId(alice.getIdentity());
    assertThat(aliceId).isGreaterThanOrEqualTo(0);

    // Drop the GAV — unregisters from all registries
    gav.drop();

    // The registry should no longer find a provider
    assertThat(GraphTraversalProviderRegistry.findProvider(database, "FOLLOWS")).isNull();

    // The captured provider reference still has a valid snapshot (not nulled on drop).
    // Operations on the stale reference should either succeed with old data or fail gracefully
    // (no NPE, no ArrayIndexOutOfBounds, no corrupted state).
    assertThat(capturedProvider.getNodeId(alice.getIdentity())).isEqualTo(aliceId);
    assertThat(capturedProvider.getRID(aliceId)).isEqualTo(alice.getIdentity());
    assertThat(capturedProvider.getNeighborIds(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isNotNull();
    assertThat(capturedProvider.isConnectedTo(aliceId,
        capturedProvider.getNodeId(bob.getIdentity()), Vertex.DIRECTION.OUT, "FOLLOWS")).isTrue();
    assertThat(capturedProvider.countEdges(aliceId, Vertex.DIRECTION.OUT, "FOLLOWS")).isEqualTo(1);

    // New queries should NOT find the provider and should fall back to OLTP
    try (final ResultSet rs = database.query("cypher",
        "MATCH (a:Person)-[:FOLLOWS]->(b:Person) RETURN a.name AS src, b.name AS tgt")) {
      assertThat(rs.hasNext()).isTrue();
      final var row = rs.next();
      assertThat((String) row.getProperty("src")).isEqualTo("Alice");
      assertThat((String) row.getProperty("tgt")).isEqualTo("Bob");
    }
  }

  // === Edge Property Tests ===

  @Test
  void edgePropertyBasic() {
    // A -[weight:1.0]-> B -[weight:2.5]-> C
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("ROAD").createProperty("weight", Type.DOUBLE);

    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    a.newEdge("ROAD", b, "weight", 1.0);
    b.newEdge("ROAD", c, "weight", 2.5);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Node")
        .withEdgeTypes("ROAD")
        .withEdgeProperties("weight")
        .build();

    assertThat(gav.hasEdgeProperties()).isTrue();

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    final int idC = gav.getNodeId(c.getIdentity());

    // Forward (OUT) edge properties
    // A has 1 outgoing edge to B with weight 1.0
    assertThat(gav.countEdges(idA, Vertex.DIRECTION.OUT, "ROAD")).isEqualTo(1);
    final NodeEdgeWeights outA = gav.edgeWeightsForSlice(idA, Vertex.DIRECTION.OUT, "ROAD", "weight", -1.0, null);
    assertThat(outA.neighbors()).containsExactly(idB);
    assertThat(outA.weights()).containsExactly(1.0);

    // B has 1 outgoing edge to C with weight 2.5
    assertThat(gav.countEdges(idB, Vertex.DIRECTION.OUT, "ROAD")).isEqualTo(1);
    final NodeEdgeWeights outB = gav.edgeWeightsForSlice(idB, Vertex.DIRECTION.OUT, "ROAD", "weight", -1.0, null);
    assertThat(outB.neighbors()).containsExactly(idC);
    assertThat(outB.weights()).containsExactly(2.5);

    // Backward (IN) edge properties — should resolve via bwdToFwd indirection
    // B has 1 incoming edge from A with weight 1.0
    assertThat(gav.countEdges(idB, Vertex.DIRECTION.IN, "ROAD")).isEqualTo(1);
    final NodeEdgeWeights inB = gav.edgeWeightsForSlice(idB, Vertex.DIRECTION.IN, "ROAD", "weight", -1.0, null);
    assertThat(inB.neighbors()).containsExactly(idA);
    assertThat(inB.weights()).containsExactly(1.0);

    // C has 1 incoming edge from B with weight 2.5
    assertThat(gav.countEdges(idC, Vertex.DIRECTION.IN, "ROAD")).isEqualTo(1);
    final NodeEdgeWeights inC = gav.edgeWeightsForSlice(idC, Vertex.DIRECTION.IN, "ROAD", "weight", -1.0, null);
    assertThat(inC.neighbors()).containsExactly(idB);
    assertThat(inC.weights()).containsExactly(2.5);

    // C has no outgoing edges
    assertThat(gav.countEdges(idC, Vertex.DIRECTION.OUT, "ROAD")).isEqualTo(0);

    gav.drop();
  }

  @Test
  void edgePropertyNoConfig() {
    // Default: no edge properties — zero overhead
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("ROAD").createProperty("weight", Type.DOUBLE);

    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    a.newEdge("ROAD", b, "weight", 3.0);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Node")
        .withEdgeTypes("ROAD")
        .build();

    assertThat(gav.hasEdgeProperties()).isFalse();
    final int idA = gav.getNodeId(a.getIdentity());
    // no columns at all: the view says it cannot serve the property rather than answering at a default weight
    assertThat(gav.edgeWeightsForSlice(idA, Vertex.DIRECTION.OUT, "ROAD", "weight", -1.0, null)).isNull();

    gav.drop();
  }

  @Test
  void edgePropertyStarTopology() {
    // Hub -> spoke1, spoke2, spoke3, spoke4, spoke5 with distinct weights
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK").createProperty("cost", Type.DOUBLE);

    database.begin();
    final MutableVertex hub = database.newVertex("Node").set("name", "hub").save();
    final MutableVertex[] spokes = new MutableVertex[5];
    final double[] expectedWeights = { 0.1, 0.2, 0.3, 0.4, 0.5 };
    for (int i = 0; i < 5; i++) {
      spokes[i] = database.newVertex("Node").set("name", "spoke" + i).save();
      hub.newEdge("LINK", spokes[i], "cost", expectedWeights[i]);
    }
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Node")
        .withEdgeTypes("LINK")
        .withEdgeProperties("cost")
        .build();

    assertThat(gav.hasEdgeProperties()).isTrue();
    final int hubId = gav.getNodeId(hub.getIdentity());
    assertThat(gav.countEdges(hubId, Vertex.DIRECTION.OUT, "LINK")).isEqualTo(5);

    // Verify all 5 edge properties are correct, and that each lands on its own spoke: the neighbours come back
    // sorted by dense id while the edges were created in spoke order, so a build that paired them by position
    // would put spoke i's cost on whichever spoke sorted i-th
    final NodeEdgeWeights hubEdges = gav.edgeWeightsForSlice(hubId, Vertex.DIRECTION.OUT, "LINK", "cost", -1.0, null);
    assertThat(hubEdges.neighbors()).isEqualTo(gav.getNeighborIds(hubId, Vertex.DIRECTION.OUT, "LINK"));
    final Set<Double> retrievedWeights = new HashSet<>();
    for (int i = 0; i < hubEdges.neighbors().length; i++) {
      retrievedWeights.add(hubEdges.weights()[i]);
      for (int spoke = 0; spoke < 5; spoke++)
        if (hubEdges.neighbors()[i] == gav.getNodeId(spokes[spoke].getIdentity()))
          assertThat(hubEdges.weights()[i]).isEqualTo(expectedWeights[spoke]);
    }
    assertThat(retrievedWeights).containsExactlyInAnyOrder(0.1, 0.2, 0.3, 0.4, 0.5);

    // Verify backward access from each spoke
    for (int i = 0; i < 5; i++) {
      final int spokeId = gav.getNodeId(spokes[i].getIdentity());
      assertThat(gav.countEdges(spokeId, Vertex.DIRECTION.IN, "LINK")).isEqualTo(1);
      final NodeEdgeWeights spokeEdges = gav.edgeWeightsForSlice(spokeId, Vertex.DIRECTION.IN, "LINK", "cost", -1.0, null);
      assertThat(spokeEdges.neighbors()).containsExactly(hubId);
      assertThat(spokeEdges.weights()).containsExactly(expectedWeights[i]);
    }

    gav.drop();
  }

  @Test
  void syncEdgePropertyUpdateReflectedInDijkstra() {
    // Issue #4513: in SYNCHRONOUS mode DeltaCollector.onAfterUpdate only handled Vertex updates,
    // so edge property changes (e.g. weight updates read by Dijkstra) were silently dropped from
    // the view until the next compaction. The fix forces a rebuild when a covered edge's property
    // changes so the columnar edge stores (read directly by the array-based algorithms) stay correct.
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("ROAD").createProperty("weight", Type.DOUBLE);

    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    final MutableVertex c = database.newVertex("Node").set("name", "C").save();
    // Two routes from A to C: direct A->C (cost 10) and indirect A->B->C (cost 1+1=2).
    a.newEdge("ROAD", c, "weight", 10.0);
    final RID edgeABrid = a.newEdge("ROAD", b, "weight", 1.0).getIdentity();
    b.newEdge("ROAD", c, "weight", 1.0);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("sync-edge-prop-4513")
        .withVertexTypes("Node")
        .withEdgeTypes("ROAD")
        .withEdgeProperties("weight")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int idA = gav.getNodeId(a.getIdentity());
    final int idC = gav.getNodeId(c.getIdentity());

    // Initially the indirect route A->B->C (cost 2) is the shortest.
    double[] dist = GraphAlgorithms.dijkstraSingleSource(gav, idA, "weight", Vertex.DIRECTION.OUT, "ROAD");
    assertThat(dist[idC]).isEqualTo(2.0);

    final long initialBuildTimestamp = gav.getBuildTimestamp();

    // Raise the A->B weight to 100 so the indirect route (cost 101) becomes more expensive
    // than the direct A->C edge (cost 10).
    database.begin();
    edgeABrid.asEdge().modify().set("weight", 100.0).save();
    database.commit();

    // The edge property update must trigger a rebuild so the new weight is visible to Dijkstra.
    final long deadline = System.currentTimeMillis() + 10_000;
    while (gav.getBuildTimestamp() == initialBuildTimestamp && System.currentTimeMillis() < deadline) {
      try {
        Thread.sleep(50);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }

    // After the rebuild Dijkstra must read the updated weight; the direct edge (cost 10) now wins.
    dist = GraphAlgorithms.dijkstraSingleSource(gav, idA, "weight", Vertex.DIRECTION.OUT, "ROAD");
    assertThat(dist[idC]).isEqualTo(10.0);

    gav.drop();
  }

  @Test
  void edgePropertyMemoryAccounted() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("LINK").createProperty("weight", Type.DOUBLE);

    database.begin();
    final MutableVertex a = database.newVertex("Node").set("name", "A").save();
    final MutableVertex b = database.newVertex("Node").set("name", "B").save();
    a.newEdge("LINK", b, "weight", 1.0);
    database.commit();

    // Build without edge properties
    final GraphAnalyticalView gavNoEdgeProps = GraphAnalyticalView.builder(database)
        .withVertexTypes("Node").withEdgeTypes("LINK").build();
    final long memWithout = gavNoEdgeProps.getMemoryUsageBytes();
    gavNoEdgeProps.drop();

    // Build with edge properties
    final GraphAnalyticalView gavWithEdgeProps = GraphAnalyticalView.builder(database)
        .withVertexTypes("Node").withEdgeTypes("LINK").withEdgeProperties("weight").build();
    final long memWith = gavWithEdgeProps.getMemoryUsageBytes();

    // Memory should be higher when edge properties are stored
    assertThat(memWith).isGreaterThan(memWithout);

    // Stats should include edge property info
    final Map<String, Object> stats = gavWithEdgeProps.getStats();
    assertThat(stats.get("edgePropertyColumns")).isEqualTo(1);
    assertThat((long) stats.get("edgePropertyMemoryBytes")).isGreaterThan(0);

    gavWithEdgeProps.drop();
  }

  // --- Edge Properties SQL Tests ---

  @Test
  void edgePropertiesSQL() {
    database.getSchema().createVertexType("EPNode");
    // a view refuses an edge property the schema does not declare (issue #12177)
    database.getSchema().createEdgeType("EPLINK").createProperty("weight", Type.DOUBLE);
    database.begin();
    final MutableVertex a = database.newVertex("EPNode").set("name", "A").save();
    final MutableVertex b = database.newVertex("EPNode").set("name", "B").save();
    a.newEdge("EPLINK", b, "weight", 3.14);
    database.commit();

    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW epView VERTEX TYPES (EPNode) EDGE TYPES (EPLINK) EDGE PROPERTIES (weight)");

    final GraphAnalyticalView gav = GraphAnalyticalViewRegistry.get(database, "epView");
    assertThat(gav).isNotNull();

    // Verify edge properties persisted
    final var extension = database.getSchema().getExtension("graphAnalyticalViews");
    final var def = extension.getJSONObject("epView");
    assertThat(def.getJSONArray("edgePropertyFilter").length()).isEqualTo(1);
    assertThat(def.getJSONArray("edgePropertyFilter").getString(0)).isEqualTo("weight");

    gav.drop();
  }

  @Test
  void selfLoopWithGAVBothDirection() {
    database.getSchema().createVertexType("SLNode");
    database.getSchema().createEdgeType("SELF_REL");

    database.begin();
    final MutableVertex node = database.newVertex("SLNode").set("name", "self").save();
    node.newEdge("SELF_REL", node); // self-loop
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("selfLoopView")
        .withVertexTypes("SLNode")
        .withEdgeTypes("SELF_REL")
        .build();

    final int nodeId = gav.getNodeId(node.getIdentity());

    // OUT direction: self-loop should return the node itself as neighbor
    assertThat(gav.countEdges(nodeId, Vertex.DIRECTION.OUT, "SELF_REL")).isEqualTo(1);
    final int[] outNeighbors = gav.getNeighborIds(nodeId, Vertex.DIRECTION.OUT, "SELF_REL");
    assertThat(outNeighbors).containsExactly(nodeId);

    // IN direction: same
    assertThat(gav.countEdges(nodeId, Vertex.DIRECTION.IN, "SELF_REL")).isEqualTo(1);
    final int[] inNeighbors = gav.getNeighborIds(nodeId, Vertex.DIRECTION.IN, "SELF_REL");
    assertThat(inNeighbors).containsExactly(nodeId);

    // BOTH direction: should return the node (deduplicated or not, depending on API contract)
    final int[] bothNeighbors = gav.getNeighborIds(nodeId, Vertex.DIRECTION.BOTH, "SELF_REL");
    assertThat(bothNeighbors).contains(nodeId);

    // ...but counting the relationships joining the pair reports the one self-loop once, however many
    // adjacency lists it is held by
    assertThat(gav.countEdgesBetween(nodeId, nodeId, Vertex.DIRECTION.OUT, "SELF_REL")).isEqualTo(1);
    assertThat(gav.countEdgesBetween(nodeId, nodeId, Vertex.DIRECTION.IN, "SELF_REL")).isEqualTo(1);
    assertThat(gav.countEdgesBetween(nodeId, nodeId, Vertex.DIRECTION.BOTH, "SELF_REL")).isEqualTo(1);

    gav.drop();
  }

  /**
   * {@code isConnectedTo} collapses a multigraph pair to a boolean, which is the wrong answer for a Cypher
   * hop onto a pinned target: the pattern matches once per relationship. The count has to survive parallel
   * edges, edge-type filtering and direction (issue #5663).
   */
  @Test
  void countEdgesBetweenReportsEveryParallelEdge() {
    database.getSchema().createVertexType("Party");
    database.getSchema().createEdgeType("PAID");
    database.getSchema().createEdgeType("REFUNDED");

    database.begin();
    final MutableVertex a = database.newVertex("Party").set("name", "A").save();
    final MutableVertex b = database.newVertex("Party").set("name", "B").save();
    final MutableVertex c = database.newVertex("Party").set("name", "C").save();
    a.newEdge("PAID", b);
    a.newEdge("PAID", b);
    a.newEdge("PAID", b);
    b.newEdge("PAID", a);
    a.newEdge("REFUNDED", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("parallelEdgesView")
        .withVertexTypes("Party")
        .withEdgeTypes("PAID", "REFUNDED")
        .build();

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    final int idC = gav.getNodeId(c.getIdentity());

    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(3);
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.IN, "PAID")).isEqualTo(1);
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.BOTH, "PAID")).isEqualTo(4);

    // the type filter still applies, and every type is counted when none is given
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "REFUNDED")).isEqualTo(1);
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT)).isEqualTo(4);
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID", "REFUNDED")).isEqualTo(4);

    // a pair nothing joins counts zero, in agreement with the boolean it replaces
    assertThat(gav.countEdgesBetween(idA, idC, Vertex.DIRECTION.BOTH, "PAID")).isZero();
    assertThat(gav.isConnectedTo(idA, idC, Vertex.DIRECTION.BOTH, "PAID")).isFalse();

    gav.drop();
  }

  /**
   * The overlay tracks a per-pair COUNT of deleted edges, not merely a deleted/not-deleted flag, so deleting
   * one of several parallel edges leaves the others discoverable: {@code isConnectedTo} and
   * {@code getNeighborIds} still report the surviving edges, only the deleted one is excluded (issue #6769 -
   * before that fix, any deletion touching a pair masked every parallel edge between it).
   * <p>
   * {@code countEdgesBetween} used to answer "unknown" (a negative value) for such a pair, because the
   * overlay's ADDED neighbours were not deletion-aware and it had no safe way to exclude a since-deleted
   * add from the second term. Since issue #6775 an add withdrawn in the same overlay window leaves no
   * deletion on record at all, so the deleted count is purely a budget against the base run and the exact
   * survivor count is just the arithmetic {@code isConnectedTo} already runs. It answers exactly now, in
   * agreement with the neighbour list on the same view rather than against it.
   */
  @Test
  void countEdgesBetweenCountsTheSurvivorsWhenTheOverlayDeletesOneOfSeveralParallelEdges() {
    database.getSchema().createVertexType("Party");
    database.getSchema().createEdgeType("PAID");

    database.begin();
    final MutableVertex a = database.newVertex("Party").set("name", "A").save();
    final MutableVertex b = database.newVertex("Party").set("name", "B").save();
    final MutableVertex c = database.newVertex("Party").set("name", "C").save();
    a.newEdge("PAID", b, "seq", 1);
    a.newEdge("PAID", b, "seq", 2);
    a.newEdge("PAID", b, "seq", 3);
    a.newEdge("PAID", c, "seq", 4);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("maskedPairView")
        .withVertexTypes("Party")
        .withEdgeTypes("PAID")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    final int idC = gav.getNodeId(c.getIdentity());
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(3);

    // Delete one of the three A->B edges
    database.begin();
    for (final var edge : a.getIdentity().asVertex().getEdges(Vertex.DIRECTION.OUT, "PAID"))
      if (Integer.valueOf(1).equals(edge.get("seq"))) {
        edge.delete();
        break;
      }
    database.commit();

    // The two survivors are counted exactly, and the count agrees with the neighbour list below
    assertThat(gav.countEdgesBetween(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(2);
    // the pair is still connected via its two surviving parallel edges, and both are still
    // discoverable - only the deleted one is excluded, not the whole pair
    assertThat(gav.isConnectedTo(idA, idB, Vertex.DIRECTION.OUT, "PAID")).isTrue();
    // A's PAID out-neighbours: 2 surviving A->B edges plus the untouched A->C edge
    assertThat(gav.getNeighborIds(idA, Vertex.DIRECTION.OUT, "PAID")).containsExactlyInAnyOrder(idB, idB, idC);

    // a pair the deletion did not touch still answers exactly
    assertThat(gav.countEdgesBetween(idA, idC, Vertex.DIRECTION.OUT, "PAID")).isEqualTo(1);

    gav.drop();
  }

  // ── ASYNCHRONOUS update mode tests ──────────────────────────────────────

  @Test
  void asynchronousUpdateModeRebuildsAfterCommit() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    // Build initial graph: Alice -> Bob
    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("FOLLOWS", bob);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("async-update")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.ASYNCHRONOUS)
        .build();

    assertThat(gav.isReady()).isTrue();
    assertThat(gav.getNodeCount()).isEqualTo(2);
    assertThat(gav.getEdgeCount()).isEqualTo(1);

    // Add a new vertex and edge — ASYNCHRONOUS mode triggers a background rebuild
    database.begin();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    bob.newEdge("FOLLOWS", charlie);
    database.commit();

    // Wait for the async rebuild to complete
    assertThat(gav.awaitReady(10, TimeUnit.SECONDS)).isTrue();

    // After rebuild, the view should reflect the new data
    assertThat(gav.getNodeCount()).isEqualTo(3);
    assertThat(gav.getEdgeCount()).isEqualTo(2);
    assertThat(gav.getNodeId(charlie.getIdentity())).isGreaterThanOrEqualTo(0);

    gav.drop();
  }

  @Test
  void asynchronousUpdateModeMultipleCommits() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("async-multi")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.ASYNCHRONOUS)
        .build();

    assertThat(gav.getNodeCount()).isEqualTo(1);

    // Rapid-fire commits — some may coalesce into a single rebuild
    for (int i = 0; i < 5; i++) {
      database.begin();
      final MutableVertex v = database.newVertex("Person").set("name", "P" + i).save();
      alice.newEdge("FOLLOWS", v);
      database.commit();
    }

    // Wait for the final rebuild to settle
    assertThat(gav.awaitReady(10, TimeUnit.SECONDS)).isTrue();

    // All 6 vertices (Alice + P0..P4) and 5 edges should be visible
    assertThat(gav.getNodeCount()).isEqualTo(6);
    assertThat(gav.getEdgeCount()).isEqualTo(5);

    gav.drop();
  }

  @Test
  void asynchronousUpdateModeStatusTransitions() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("async-status")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.ASYNCHRONOUS)
        .build();

    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);

    // Commit triggers async rebuild — status should transition through BUILDING back to READY
    database.begin();
    database.newVertex("Person").set("name", "Bob").save();
    database.commit();

    assertThat(gav.awaitReady(10, TimeUnit.SECONDS)).isTrue();
    assertThat(gav.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(gav.isStale()).isFalse();
    assertThat(gav.getNodeCount()).isEqualTo(2);

    gav.drop();
  }

  /**
   * Regression stress test for the awaitReady race: between rebuilds, the worker resets
   * asyncRebuildNeeded=false a moment before flipping status to BUILDING. A reader doing
   * the two volatile reads non-atomically can see status=READY together with
   * asyncRebuildNeeded=false and return early on a stale snapshot. Many iterations of
   * rapid-fire commits widen the window enough to fail consistently.
   */
  @Test
  void asynchronousUpdateModeAwaitReadyConvergesAfterRapidCommits() throws Exception {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("async-stress")
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.ASYNCHRONOUS)
        .build();

    final int iterations = 50;
    final int commitsPerIteration = 5;
    int expectedNodeCount = 1; // Alice
    int expectedEdgeCount = 0;
    for (int it = 0; it < iterations; it++) {
      for (int i = 0; i < commitsPerIteration; i++) {
        database.begin();
        final MutableVertex v = database.newVertex("Person").set("name", "P" + it + "_" + i).save();
        alice.newEdge("FOLLOWS", v);
        database.commit();
        expectedNodeCount++;
        expectedEdgeCount++;
      }

      assertThat(gav.awaitReady(10, TimeUnit.SECONDS)).as("iteration %d", it).isTrue();
      assertThat(gav.getNodeCount()).as("nodeCount after iteration %d", it).isEqualTo(expectedNodeCount);
      assertThat(gav.getEdgeCount()).as("edgeCount after iteration %d", it).isEqualTo(expectedEdgeCount);
    }

    gav.drop();
  }

  // ---- GAVExpandInto tests ----

  @Test
  void gavExpandIntoCSRFastPath() {
    // Triangle: A->B->C->A — the last relationship triggers ExpandInto (both endpoints bound)
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    alice.newEdge("KNOWS", bob);
    bob.newEdge("KNOWS", charlie);
    charlie.newEdge("KNOWS", alice);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("expandIntoCSR")
        .withEdgeTypes("KNOWS")
        .build();

    // Triangle query: third relationship uses ExpandInto (both a and c already bound)
    final ResultSet rs = database.command("cypher",
        """
        MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a) \
        RETURN a.name AS a, b.name AS b, c.name AS c ORDER BY a""");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("a") + "->" + r.getProperty("b") + "->" + r.getProperty("c"));
    }
    rs.close();

    assertThat(results).hasSize(3);
    assertThat(results).contains("Alice->Bob->Charlie", "Bob->Charlie->Alice", "Charlie->Alice->Bob");

    gav.drop();
  }

  @Test
  void gavExpandIntoOLTPFallback() {
    // Build GAV, then add a new vertex+edge outside GAV mapping — forces OLTP fallback
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    alice.newEdge("KNOWS", bob);
    bob.newEdge("KNOWS", alice);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("expandIntoFallback")
        .withEdgeTypes("KNOWS")
        .build();

    // Add new vertex after GAV build — not in CSR mapping
    database.begin();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    charlie.newEdge("KNOWS", alice);
    alice.newEdge("KNOWS", charlie);
    database.commit();

    // Triangle query: Charlie is not in GAV, so OLTP fallback kicks in for connectivity check
    final ResultSet rs = database.command("cypher",
        """
        MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) \
        RETURN a.name AS a, b.name AS b ORDER BY a, b""");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("a") + "->" + r.getProperty("b"));
    }
    rs.close();

    // Alice<->Bob and Alice<->Charlie are mutual — all form 2-cycles
    assertThat(results).contains("Alice->Bob", "Bob->Alice", "Alice->Charlie", "Charlie->Alice");

    gav.drop();
  }

  @Test
  void gavExpandIntoBothDirection() {
    // Test BOTH direction with undirected pattern matching
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");

    database.begin();
    final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex charlie = database.newVertex("Person").set("name", "Charlie").save();
    // A->B, B->C, C->A (directed triangle)
    alice.newEdge("KNOWS", bob);
    bob.newEdge("KNOWS", charlie);
    charlie.newEdge("KNOWS", alice);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withName("expandIntoBoth")
        .withEdgeTypes("KNOWS")
        .build();

    // Undirected triangle: (a)-[:KNOWS]-(b)-[:KNOWS]-(c)-[:KNOWS]-(a) — BOTH direction for expand-into
    final ResultSet rs = database.command("cypher",
        """
        MATCH (a:Person)-[:KNOWS]-(b:Person)-[:KNOWS]-(c:Person)-[:KNOWS]-(a) \
        WHERE a.name < b.name AND b.name < c.name \
        RETURN a.name AS a, b.name AS b, c.name AS c""");

    final List<String> results = new ArrayList<>();
    while (rs.hasNext()) {
      final var r = rs.next();
      results.add(r.getProperty("a") + "-" + r.getProperty("b") + "-" + r.getProperty("c"));
    }
    rs.close();

    // With undirected edges and the ordering constraint, should find exactly one triangle
    assertThat(results).hasSize(1);
    assertThat(results).containsExactly("Alice-Bob-Charlie");

    gav.drop();
  }

  /**
   * Regression for issue #4585: getDegrees() must zero the caller's buffer before filling it.
   * Callers reuse buffers (zero-GC pattern), so a missing CSR or an oversized buffer must not leave
   * stale values that the overlay would then accumulate onto.
   */
  @Test
  void getDegreesClearsReusedBuffer() {
    // A -> B -> C
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "Alice").save();
    final MutableVertex b = database.newVertex("Person").set("name", "Bob").save();
    final MutableVertex c = database.newVertex("Person").set("name", "Charlie").save();
    a.newEdge("FOLLOWS", b);
    b.newEdge("FOLLOWS", c);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    final int nodeCount = gav.getNodeCount();
    assertThat(nodeCount).isEqualTo(3);

    // Case 1: oversized buffer pre-filled with stale sentinel values. The CSR fast path only writes
    // indices [0, nodeCount); the tail must be zeroed, not left stale.
    final int[] degrees = new int[nodeCount + 3];
    Arrays.fill(degrees, 999);
    gav.getDegrees(degrees, Vertex.DIRECTION.OUT, "FOLLOWS");

    final int idA = gav.getNodeId(a.getIdentity());
    final int idB = gav.getNodeId(b.getIdentity());
    final int idC = gav.getNodeId(c.getIdentity());
    assertThat(degrees[idA]).isEqualTo(1); // A -> B
    assertThat(degrees[idB]).isEqualTo(1); // B -> C
    assertThat(degrees[idC]).isEqualTo(0); // C has no outgoing
    for (int i = nodeCount; i < degrees.length; i++)
      assertThat(degrees[i]).as("tail index %d must be zeroed", i).isEqualTo(0);

    // Case 2: missing CSR for the requested edge type (no edges of that type in the view). The whole
    // buffer must come back zeroed instead of retaining stale values.
    Arrays.fill(degrees, 999);
    gav.getDegrees(degrees, Vertex.DIRECTION.OUT, "NONEXISTENT");
    for (int i = 0; i < degrees.length; i++)
      assertThat(degrees[i]).as("missing-CSR index %d must be zeroed", i).isEqualTo(0);

    gav.drop();
  }

  // --- getMeanEdgesPerConnectedPair (issue #5834): exact multiplicity from the CSR, so the Cypher
  // optimizer can skip StatisticsProvider's sampled estimate when a view covers the edge type ---

  @Test
  void meanEdgesPerConnectedPairComputesTheExactValueFromTheCSR() {
    // pair (a,b) joined by 3 parallel edges, pair (c,d) joined by 1: exact mean = 4 edges / 2 pairs = 2.0.
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    for (int i = 0; i < 3; i++)
      a.newEdge("FOLLOWS", b);
    final MutableVertex c = database.newVertex("Person").save();
    final MutableVertex d = database.newVertex("Person").save();
    c.newEdge("FOLLOWS", d);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    assertThat(gav.getMeanEdgesPerConnectedPair("FOLLOWS")).isEqualTo(2.0);

    gav.drop();
  }

  @Test
  void meanEdgesPerConnectedPairOnASimpleGraphIsOne() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "FOLLOWS" });

    assertThat(gav.getMeanEdgesPerConnectedPair("FOLLOWS")).isEqualTo(1.0);

    gav.drop();
  }

  @Test
  void meanEdgesPerConnectedPairIsUnknownWhenTheViewHasNoCSRForTheType() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");
    database.getSchema().createEdgeType("BLOCKS"); // present in schema, but excluded from the view below

    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    // View built covering only BLOCKS - no CSR entry for FOLLOWS, caller must fall back to sampling.
    final GraphAnalyticalView gav = new GraphAnalyticalView(database);
    gav.build(new String[] { "Person" }, new String[] { "BLOCKS" });

    assertThat(gav.getMeanEdgesPerConnectedPair("FOLLOWS")).isNegative();

    gav.drop();
  }

  @Test
  void meanEdgesPerConnectedPairIsUnknownWhileADeltaOverlayIsActive() {
    // A SYNCHRONOUS view applies post-commit changes to an in-memory overlay rather than rebuilding the
    // CSR immediately. The overlay is not scanned by the multiplicity computation, so answering from the
    // CSR alone would silently ignore the just-added edges - the honest answer is "unknown".
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("FOLLOWS");

    database.begin();
    final MutableVertex a = database.newVertex("Person").save();
    final MutableVertex b = database.newVertex("Person").save();
    a.newEdge("FOLLOWS", b);
    database.commit();

    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
        .withVertexTypes("Person")
        .withEdgeTypes("FOLLOWS")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    assertThat(gav.getMeanEdgesPerConnectedPair("FOLLOWS")).isEqualTo(1.0);

    database.begin();
    a.asVertex().modify().newEdge("FOLLOWS", b);
    database.commit();

    assertThat(gav.getMeanEdgesPerConnectedPair("FOLLOWS")).isNegative();

    gav.drop();
  }
}
