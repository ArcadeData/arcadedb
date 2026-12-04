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
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #4586: the {@link GraphAnalyticalViewRegistry} must not accumulate
 * entries for closed databases. Database lifetime is governed by explicit cleanup (the registry
 * entry is removed on {@code Database.close()} via {@code shutdownAll}), so a sequence of
 * open/register/close cycles must leave the static registry at its baseline size.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GraphAnalyticalViewRegistryTest {
  private static final String DB_PATH = "./target/databases/gav-registry-test";

  @BeforeEach
  @AfterEach
  void cleanup() {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @SuppressWarnings("unchecked")
  private static int registrySize() throws Exception {
    final Field f = GraphAnalyticalViewRegistry.class.getDeclaredField("REGISTRY");
    f.setAccessible(true);
    final Map<Database, ?> map = (Map<Database, ?>) f.get(null);
    synchronized (map) {
      return map.size();
    }
  }

  @Test
  void closeRemovesRegistryEntryNoAccumulation() throws Exception {
    final int baseline = registrySize();

    // Open the database, register a named GAV, then close. Repeat a few times: a defeated
    // WeakHashMap (value strongly references its key) would still be cleaned up here because
    // close() removes the entry explicitly, so the registry must return to its baseline size.
    // On reopen the named GAV is auto-loaded from schema persistence, so only build it once.
    for (int i = 0; i < 3; i++) {
      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      final Database db = factory.exists() ? factory.open() : factory.create();
      try {
        db.getSchema().getOrCreateVertexType("Person");
        db.getSchema().getOrCreateEdgeType("FOLLOWS");

        if (GraphAnalyticalViewRegistry.get(db, "social-graph") == null)
          GraphAnalyticalView.builder(db)
              .withName("social-graph")
              .withVertexTypes("Person")
              .withEdgeTypes("FOLLOWS")
              .build();

        assertThat(GraphAnalyticalViewRegistry.get(db, "social-graph")).isNotNull();
        assertThat(registrySize()).isEqualTo(baseline + 1);
      } finally {
        db.close();
      }

      // After close(), shutdownAll() must have removed the database's entry: no accumulation.
      assertThat(registrySize()).isEqualTo(baseline);
    }
  }

  @Test
  void dropRemovesRegistryEntry() throws Exception {
    final int baseline = registrySize();

    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    final Database db = factory.create();
    db.getSchema().getOrCreateVertexType("Person");
    GraphAnalyticalView.builder(db).withName("v").withVertexTypes("Person").build();
    assertThat(registrySize()).isEqualTo(baseline + 1);

    db.drop();

    assertThat(registrySize()).isEqualTo(baseline);
  }

  /**
   * Issue #11439: a database that opens with {@code arcadedb.gavAutoCreate} on and no view of its own gets a Graph Analytical
   * View built automatically, when its graph is small enough for the edge threshold and the heap budget.
   */
  @Nested
  class GavAutoCreate extends TestHelper {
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

    // Regression: #11439
    @Test
    void offByDefault() {
      assertThat(GlobalConfiguration.GAV_AUTO_CREATE.getValueAsBoolean()).isFalse();
      reopenDatabase();
      assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    }

    // Regression: #11439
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

    // Regression: #11439
    @Test
    void aGraphOverTheEdgeThresholdGetsNone() {
      GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
      GlobalConfiguration.GAV_AUTO_CREATE_MAX_EDGES.setValue(1L);
      reopenDatabase();
      assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    }

    // Regression: #11439
    @Test
    void aViewOverTheHeapBudgetIsNotBuilt() {
      GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
      GlobalConfiguration.GAV_AUTO_CREATE_MAX_HEAP_PERCENT.setValue(0);
      reopenDatabase();
      assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    }

    // Regression: #11439
    @Test
    void aDatabaseWithAViewOfItsOwnGetsNone() {
      GraphAnalyticalView.builder(database).withName("mine").withEdgeTypes("Knows").build();
      GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
      reopenDatabase();

      assertThat(GraphAnalyticalViewRegistry.get(database, "mine")).isNotNull();
      assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    }

    // Regression: #11439
    @Test
    void aGraphWithoutEdgesGetsNone() {
      database.transaction(() -> database.command("sql", "DELETE FROM Knows"));
      GlobalConfiguration.GAV_AUTO_CREATE.setValue(true);
      reopenDatabase();
      assertThat(GraphAnalyticalViewRegistry.get(database, AUTO)).isNull();
    }

    // Regression: #11439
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

    // Regression: #11439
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

    // Regression: #11439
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

    // Regression: #11439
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

    // Regression: #11439
    @Test
    void estimateAndBudget() {
      assertThat(GraphAnalyticalViewAutoCreate.estimateBytes(10, 100, 2)).isEqualTo(100 * 8 + 10 * (16 + 2 * 8));
      assertThat(GraphAnalyticalViewAutoCreate.budgetBytes(10, 1_000)).isEqualTo(100);
      assertThat(GraphAnalyticalViewAutoCreate.budgetBytes(0, 1_000)).isZero();
      assertThat(GraphAnalyticalViewAutoCreate.budgetBytes(500, 1_000)).isEqualTo(1_000);
    }
  }

  /**
   * Regression for #12389: the builder registered a named view before saving its definition, and nothing took the
   * registration back when the save failed (a replica refusing the schema change, a user without {@code UPDATE_SCHEMA}, an
   * I/O error). The database was left with a live view that answered queries until the next open and was then gone, its
   * definition stored nowhere. A failed save now leaves no view behind, under the name nor as a traversal provider.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class GavFailedSaveLeavesNoView extends TestHelper {
    private static final String REFUSAL = "issue 12389: the definition cannot be saved";

    @BeforeEach
    void setupGraph() {
      database.getSchema().createVertexType("P");
      database.getSchema().createEdgeType("K");
      database.transaction(() -> {
        final MutableVertex a = database.newVertex("P").save();
        final MutableVertex b = database.newVertex("P").save();
        a.newEdge("K", b);
      });
    }

    // Regression: #12389
    @Test
    void aFailedSaveOfBuildLeavesNoView() {
      assertFailedSaveLeavesNoView("gvSync", GraphAnalyticalViewBuilder::build);
    }

    // Regression: #12389
    @Test
    void aFailedSaveOfBuildAsyncLeavesNoView() {
      assertFailedSaveLeavesNoView("gvAsync", GraphAnalyticalViewBuilder::buildAsync);
    }

    // Regression: #12389
    @Test
    void aNameAlreadyTakenKeepsTheViewThatHoldsIt() {
      final GraphAnalyticalView first = GraphAnalyticalView.builder(database).withName("gvTaken").build();
      try {
        assertThatThrownBy(() -> GraphAnalyticalView.builder(database).withName("gvTaken").withEdgeTypes("K").build())
            .isInstanceOf(AlreadyExistsException.class);
        assertThat(GraphAnalyticalViewRegistry.get(database, "gvTaken")).isSameAs(first);
        // the refused builder did not overwrite the definition of the view that holds the name
        assertThat(GraphAnalyticalViewPersistence.getDefinitions(database)).containsKey("gvTaken");
        assertThat(GraphAnalyticalViewPersistence.toJSON(first).toString())
            .isEqualTo(database.getSchema().getExtension(GraphAnalyticalViewPersistence.EXTENSION_KEY).getJSONObject("gvTaken")
                .toString());
      } finally {
        first.drop();
      }
    }

    // Regression: #12389
    @Test
    void theViewThatFailedDoesNotFreeANameAnotherViewHolds() {
      final GraphAnalyticalView holder = GraphAnalyticalView.builder(database).withName("gvHeld").build();
      try {
        // a view of the same name that is not the registered one (the old instance of a name built again) shuts down
        final GraphAnalyticalView stray = new GraphAnalyticalView(database, "gvHeld", null, null, null, null,
            GraphAnalyticalView.UpdateMode.OFF);
        stray.shutdown();
        assertThat(GraphAnalyticalViewRegistry.get(database, "gvHeld")).isSameAs(holder);
      } finally {
        holder.drop();
      }
    }

    private void assertFailedSaveLeavesNoView(final String name, final Function<GraphAnalyticalViewBuilder, GraphAnalyticalView> build) {
      final int providersBefore = GraphTraversalProviderRegistry.getProviders(database).size();
      // the save of the definition is refused, as an HA replica refuses a schema change (schemaChangesNeedTheLeader)
      final LocalDatabase local = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();
      local.refuseWrites(REFUSAL, true);
      try {
        assertThatThrownBy(() -> build.apply(GraphAnalyticalView.builder(database).withName(name)))
            .isInstanceOf(DatabaseNotAvailableException.class);
      } finally {
        local.acceptWrites(REFUSAL);
      }

      assertThat(GraphAnalyticalViewRegistry.get(database, name)).as("no view is left registered under the name").isNull();
      assertThat(GraphAnalyticalViewPersistence.getDefinitions(database)).doesNotContainKey(name);
      assertThat(GraphTraversalProviderRegistry.getProviders(database)).as("no view is left serving traversals")
          .hasSize(providersBefore);

      // the name is free: the same build succeeds once the save is accepted
      final GraphAnalyticalView view = build.apply(GraphAnalyticalView.builder(database).withName(name));
      try {
        assertThat(GraphAnalyticalViewRegistry.get(database, name)).isSameAs(view);
        assertThat(GraphAnalyticalViewPersistence.getDefinitions(database)).containsKey(name);
      } finally {
        view.drop();
      }
    }
  }
}
