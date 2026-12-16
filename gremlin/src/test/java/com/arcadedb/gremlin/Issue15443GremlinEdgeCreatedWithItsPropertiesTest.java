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
package com.arcadedb.gremlin;

import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.utility.FileUtils;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15443 on the Gremlin side: {@code addEdge} and {@code addE().property()} created the edge without its
 * properties and then saved it again with them, and so did the GraphSON importer. On an edge type with partitioned bucket selection
 * the second save changes the partition key of a stored record, which is refused, and a MANDATORY property was refused at the first
 * save. Each edge is now created once, with its properties. The key 50 maps to the third bucket of a 3-bucket type.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15443GremlinEdgeCreatedWithItsPropertiesTest {
  private static final String PATH     = "./target/test-gremlin-15443-edge-properties";
  private static final File   GRAPHSON = new File("target/issue15443.graphson");

  private ArcadeGraph graph;
  private Database    database;

  @BeforeEach
  void setup() {
    FileUtils.deleteRecursively(new File(PATH));
    graph = ArcadeGraph.open(PATH);
    database = (Database) graph.getDatabase();
    database.command("sql", "CREATE VERTEX TYPE MV");
    database.command("sql", "CREATE EDGE TYPE ME BUCKETS 3");
    database.command("sql", "CREATE PROPERTY ME.k INTEGER");
    database.command("sql", "CREATE INDEX ON ME (k) UNIQUE");
    database.command("sql", "ALTER TYPE ME BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.command("sql", "CREATE EDGE TYPE MANDATORY_E");
    database.command("sql", "CREATE PROPERTY MANDATORY_E.w INTEGER (mandatory true)");
  }

  @AfterEach
  void teardown() {
    if (graph != null) {
      if (graph.tx().isOpen())
        graph.tx().rollback();
      graph.drop();
    }
    FileUtils.deleteRecursively(new File(PATH));
    GRAPHSON.delete();
  }

  @Test
  void addEdgeCreatesAPartitionedEdgeWithItsKey() {
    graph.tx().open();
    final Vertex a = graph.addVertex("MV");
    final Vertex b = graph.addVertex("MV");
    final Edge edge = a.addEdge("ME", b, "k", 50);
    graph.tx().commit();

    assertThat(edge.<Integer>value("k")).isEqualTo(50);
    assertPartitionedEdgeStored();
  }

  /** The graph does not support null values, so a later null of a repeated key removes the value an earlier pair gave it. */
  @Test
  void addEdgeWithARepeatedKeyEndingInNullCreatesTheEdgeWithoutIt() {
    graph.tx().open();
    final Vertex a = graph.addVertex("MV");
    final Vertex b = graph.addVertex("MV");
    final Edge removed = a.addEdge("MANDATORY_E", b, "w", 1, "x", 1, "x", null);
    final Edge restored = a.addEdge("MANDATORY_E", b, "w", 2, "x", null, "x", 3);
    graph.tx().commit();

    assertThat(removed.keys()).containsExactly("w");
    assertThat(restored.<Integer>value("x")).isEqualTo(3);
    assertThat(database.query("sql", "SELECT FROM MANDATORY_E WHERE w = 1").next().hasProperty("x")).isFalse();
  }

  /**
   * A null the graph does not support means "no such property", so on a CREATE the schema default fills it, as it does for
   * {@code addVertex}: the engine applies a default to the properties a new record does not carry (issue #10194).
   */
  @Test
  void aNullPropertyOfANewEdgeTakesTheDefaultAsANewVertexDoes() {
    database.command("sql", "CREATE PROPERTY MV.d INTEGER (default 7)");
    database.command("sql", "CREATE PROPERTY MANDATORY_E.d INTEGER (default 7)");
    graph.tx().open();
    final Vertex a = graph.addVertex(T.label, "MV", "d", null);
    final Vertex b = graph.addVertex("MV");
    final Edge edge = a.addEdge("MANDATORY_E", b, "w", 1, "d", null);
    graph.tx().commit();

    assertThat(a.<Integer>value("d")).isEqualTo(7);
    assertThat(edge.<Integer>value("d")).isEqualTo(7);
  }

  @Test
  void addEPropertyCreatesAPartitionedEdgeWithItsKey() {
    final GraphTraversalSource g = graph.traversal();
    graph.tx().open();
    final Vertex a = g.addV("MV").next();
    final Vertex b = g.addV("MV").next();
    g.addE("ME").from(a).to(b).property("k", 50).iterate();
    graph.tx().commit();

    assertPartitionedEdgeStored();
  }

  /** Correlated: the edge is created with its properties, so it is never updated right after its creation. */
  @Test
  void addEPropertyCreatesAnEdgeWithAMandatoryPropertyWithoutUpdatingIt() {
    final AtomicInteger edgeUpdates = new AtomicInteger();
    final BeforeRecordUpdateListener onUpdate = record -> {
      if (record instanceof com.arcadedb.graph.Edge)
        edgeUpdates.incrementAndGet();
      return true;
    };
    database.getEvents().registerListener(onUpdate);
    try {
      final GraphTraversalSource g = graph.traversal();
      graph.tx().open();
      final Vertex a = g.addV("MV").next();
      final Vertex b = g.addV("MV").next();
      g.addE("MANDATORY_E").from(a).to(b).property("w", 7).iterate();
      graph.tx().commit();
    } finally {
      database.getEvents().unregisterListener(onUpdate);
    }

    assertThat(edgeUpdates.get()).isZero();
    final List<Result> edges = database.query("sql", "SELECT FROM MANDATORY_E").stream().toList();
    assertThat(edges).hasSize(1);
    assertThat(edges.getFirst().<Integer>getProperty("w")).isEqualTo(7);
  }

  /**
   * Ids that are not RIDs go through the importer's own edge creation. A file with RID ids is read by TinkerPop's
   * {@code GraphSONReader}, which adds each edge and then sets its properties one by one: that path is TinkerPop's.
   */
  @Test
  void graphSONImportCreatesAPartitionedEdgeWithItsKey() throws Exception {
    Files.writeString(GRAPHSON.toPath(), """
        {"id":"v-a","label":"MV","outE":{"ME":[{"id":"e-1","inV":"v-b","properties":{"k":{"@type":"g:Int32","@value":50}}}]},"properties":{"name":[{"id":{"@type":"g:Int64","@value":0},"value":"a"}]}}
        {"id":"v-b","label":"MV","inE":{"ME":[{"id":"e-1","outV":"v-a","properties":{"k":{"@type":"g:Int32","@value":50}}}]},"properties":{"name":[{"id":{"@type":"g:Int64","@value":1},"value":"b"}]}}
        """, StandardCharsets.UTF_8);

    database.command("sql", "IMPORT DATABASE file://" + GRAPHSON.getAbsolutePath());

    assertPartitionedEdgeStored();
  }

  private void assertPartitionedEdgeStored() {
    final List<Result> edges = database.query("sql", "SELECT FROM ME WHERE k = 50").stream().toList();
    assertThat(edges).hasSize(1);
    final RID rid = edges.getFirst().getIdentity().orElseThrow();
    assertThat(database.getSchema().getBucketById(rid.getBucketId()).getName()).isEqualTo("ME_2");
  }
}
