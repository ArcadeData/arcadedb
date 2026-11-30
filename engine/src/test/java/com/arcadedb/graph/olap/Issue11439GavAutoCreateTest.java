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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #11439: a database that opens with {@code arcadedb.gavAutoCreate} on and no view of its own gets a Graph Analytical
 * View built automatically, when its graph is small enough for the edge threshold and the heap budget.
 */
class Issue11439GavAutoCreateTest extends TestHelper {
  private static final String AUTO = GraphAnalyticalViewAutoCreate.VIEW_NAME;

  @BeforeEach
  void setupGraph() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("Knows");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      final MutableVertex c = database.newVertex("Person").set("name", "c").save();
      a.newEdge("Knows", b);
      b.newEdge("Knows", c);
    });
  }

  @Override
  protected void endTest() {
    GlobalConfiguration.GAV_AUTO_CREATE.reset();
    GlobalConfiguration.GAV_AUTO_CREATE_MAX_EDGES.reset();
    GlobalConfiguration.GAV_AUTO_CREATE_MAX_HEAP_PERCENT.reset();
    GlobalConfiguration.GAV_PERSIST_CSR.reset();
  }

  @Test
  void offByDefault() {
    assertThat(GlobalConfiguration.GAV_AUTO_CREATE.getValueAsBoolean()).isFalse();
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
  }

  @Test
  void aSmallGraphGetsATopologyOnlySynchronousView() {
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    reopenDatabase();

    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, AUTO);
    assertThat(view).isNotNull();
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(view.getUpdateMode()).isEqualTo(GraphAnalyticalView.UpdateMode.SYNCHRONOUS);
    assertThat(view.getPropertyFilter()).isEmpty();
    assertThat(view.getNodeCount()).isEqualTo(3);
    assertThat(view.getEdgeCount()).isEqualTo(2);
    // the definition is not saved: the decision is taken again at the next open
    assertThat(GraphAnalyticalViewPersistence.getDefinitions(database)).doesNotContainKey(AUTO);

    // it follows the commits, so a traversal sees the new edge
    database.transaction(() -> {
      final MutableVertex d = database.newVertex("Person").set("name", "d").save();
      try (final ResultSet rs = database.query("sql", "SELECT FROM Person WHERE name = 'c'")) {
        rs.next().getVertex().get().modify().newEdge("Knows", d);
      }
    });
    assertThat(view.isStale()).isFalse();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (:Person {name:'a'})-[:Knows*1..3]->(x:Person) RETURN count(x) AS n")) {
      assertThat(rs.next().<Number>getProperty("n").longValue()).isEqualTo(3L);
    }
  }

  @Test
  void aGraphOverTheEdgeThresholdGetsNone() {
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    GlobalConfiguration.GAV_AUTO_CREATE_MAX_EDGES.setValue(1L);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
  }

  @Test
  void aViewOverTheHeapBudgetIsNotBuilt() {
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    GlobalConfiguration.GAV_AUTO_CREATE_MAX_HEAP_PERCENT.setValue(0);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
  }

  @Test
  void aDatabaseWithAViewOfItsOwnGetsNone() {
    GraphAnalyticalView.builder(database).withName("mine").withEdgeTypes("Knows").build();
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    reopenDatabase();

    assertThat(GraphAnalyticalViewRegistry.get(database, "mine")).isNotNull();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
  }

  @Test
  void aGraphWithoutEdgesGetsNone() {
    database.transaction(() -> database.command("sql", "DELETE FROM Knows"));
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
  }

  @Test
  void thePersistedCsrIsReusedAndDeletedOnceTheSettingIsOff() {
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO).awaitReady(30, TimeUnit.SECONDS)).isTrue();

    // clean close with nothing committed since the build: the CSR is persisted and restored on open
    reopenDatabase();
    final File csr = GraphAnalyticalViewCSRPersistence.fileFor(database, AUTO);
    assertThat(csr).isFile();
    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, AUTO);
    assertThat(restored.awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr()).isTrue();
    assertThat(restored.getEdgeCount()).isEqualTo(2);

    GlobalConfiguration.GAV_AUTO_CREATE.setValue(false);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, AUTO)).doesNotExist();
  }

  @Test
  void theAutomaticViewIsListedAndCanBeDroppedByName() {
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO).awaitReady(30, TimeUnit.SECONDS)).isTrue();

    try (final ResultSet rs = database.query("sql", "SELECT name FROM schema:graphAnalyticalViews")) {
      assertThat(rs.stream().map(r -> r.<String>getProperty("name")).toList()).contains(AUTO);
    }
    // the name is taken, and the view can be rebuilt like any other
    assertThatThrownBy(() -> database.command("sql", "CREATE GRAPH ANALYTICAL VIEW " + AUTO)).isInstanceOf(AlreadyExistsException.class);
    database.command("sql", "REBUILD GRAPH ANALYTICAL VIEW " + AUTO);
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO).awaitReady(30, TimeUnit.SECONDS)).isTrue();

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW " + AUTO);
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();

    // nothing records the DROP: the decision is taken again at the next open, as the setting documents
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNotNull();
  }

  @Test
  void thePersistedCsrIsDeletedWhenTheGraphOutgrowsTheLimits() {
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO).awaitReady(30, TimeUnit.SECONDS)).isTrue();
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO).awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, AUTO)).isFile();

    // the setting stays on, but the graph is now over the edge threshold
    GlobalConfiguration.GAV_AUTO_CREATE_MAX_EDGES.setValue(1L);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, AUTO)).doesNotExist();
  }

  @Test
  void thePersistedCsrIsDeletedOnceTheDatabaseHasAViewOfItsOwn() {
    GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO).awaitReady(30, TimeUnit.SECONDS)).isTrue();
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO).awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, AUTO)).isFile();

    GraphAnalyticalView.builder(database).withName("mine").withEdgeTypes("Knows").build();
    reopenDatabase();
    assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    assertThat(GraphAnalyticalViewCSRPersistence.fileFor(database, AUTO)).doesNotExist();
  }

  @Test
  void estimateAndBudget() {
    assertThat(GraphAnalyticalViewAutoCreate.estimateBytes(10, 100, 2)).isEqualTo(100 * 8 + 10 * (16 + 2 * 8));
    assertThat(GraphAnalyticalViewAutoCreate.budgetBytes(10, 1_000)).isEqualTo(100);
    assertThat(GraphAnalyticalViewAutoCreate.budgetBytes(0, 1_000)).isZero();
    assertThat(GraphAnalyticalViewAutoCreate.budgetBytes(500, 1_000)).isEqualTo(1_000);
  }
}
