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
package com.arcadedb.server.gremlin;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.gremlin.ArcadeGraph;
import com.arcadedb.server.BaseGraphServerTest;
import org.apache.tinkerpop.gremlin.groovy.engine.GremlinExecutor;
import org.apache.tinkerpop.gremlin.process.traversal.Bytecode;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;
import org.apache.tinkerpop.gremlin.util.Tokens;
import org.apache.tinkerpop.gremlin.util.function.Lambda;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.junit.jupiter.api.Test;

import javax.script.Bindings;
import javax.script.SimpleBindings;

import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The traversal source {@code g} stands for the database it resolves to at the time of each request, the one the request is
 * checked against. A database created after {@code g} was first used can change that target: {@code g} then follows it, in
 * every place the manager hands it out - the traversal source lookup, the script bindings, the bindings of the executor and the
 * database a running request is registered on.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ArcadeGraphManagerDefaultSourceIT extends BaseGraphServerTest {

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  @Test
  void defaultSourceFollowsTheDatabaseItResolvesTo() {
    ArcadeGraphManager.setServer(getServer(0));
    final ArcadeGraphManager manager = new ArcadeGraphManager(new Settings());

    createDatabaseWithItems("alpha", 3);
    assertThat(databaseNameOf(manager.getTraversalSource("g"))).isEqualTo("alpha");
    assertThat(itemsOf(manager.getTraversalSource("g"))).isEqualTo(3L);

    // THE DATABASE 'g' RESOLVES TO IS NOW ANOTHER ONE
    createDatabaseWithItems("graph", 1);

    final TraversalSource source = manager.getTraversalSource("g");
    assertThat(databaseNameOf(source)).isEqualTo("graph");
    assertThat(itemsOf(source)).isEqualTo(1L);

    // THE SOURCE OF EACH DATABASE, BY ITS NAME, IS NOT AFFECTED
    assertThat(databaseNameOf(manager.getTraversalSource("alpha"))).isEqualTo("alpha");
    assertThat(databaseNameOf(manager.getTraversalSource("graph"))).isEqualTo("graph");
  }

  @Test
  void scriptBindingOfTheDefaultSourceFollowsTheDatabaseItResolvesTo() {
    ArcadeGraphManager.setServer(getServer(0));
    final ArcadeGraphManager manager = new ArcadeGraphManager(new Settings());
    final LiveScriptBindings live = new LiveScriptBindings(new SimpleBindings(), manager);

    createDatabaseWithItems("alpha", 3);
    assertThat(databaseNameOf((TraversalSource) manager.getScriptBinding("g"))).isEqualTo("alpha");
    assertThat(databaseNameOf((TraversalSource) live.get("g"))).isEqualTo("alpha");

    createDatabaseWithItems("graph", 1);

    assertThat(databaseNameOf((TraversalSource) manager.getScriptBinding("g"))).isEqualTo("graph");
    assertThat(databaseNameOf((TraversalSource) live.get("g"))).isEqualTo("graph");
    assertThat(itemsOf((TraversalSource) live.get("g"))).isEqualTo(1L);
    assertThat(manager.getScriptBindingNames()).contains("g");
    assertThat(databaseNameOf((TraversalSource) live.entrySet().stream().filter(e -> "g".equals(e.getKey())).findFirst().orElseThrow()
        .getValue())).isEqualTo("graph");
  }

  @Test
  void bindingsHandedOutForTheDefaultSourceFollowTheDatabaseItResolvesTo() {
    ArcadeGraphManager.setServer(getServer(0));
    final ArcadeGraphManager manager = new ArcadeGraphManager(new Settings());

    createDatabaseWithItems("alpha", 3);
    assertThat(databaseNameOf((TraversalSource) manager.getAsBindings().get("g"))).isEqualTo("alpha");

    createDatabaseWithItems("graph", 1);

    assertThat(databaseNameOf((TraversalSource) manager.getAsBindings().get("g"))).isEqualTo("graph");
  }

  @Test
  void bindingsOfTheExecutorFollowTheDatabaseTheDefaultSourceResolvesTo() throws Exception {
    ArcadeGraphManager.setServer(getServer(0));
    final ArcadeGraphManager manager = new ArcadeGraphManager(new Settings());
    final GremlinExecutor executor = GremlinExecutor.build().create();
    try {
      // THE EXECUTOR'S OWN COPY OF THE GLOBAL BINDINGS, WHICH A LAMBDA REQUEST IS EVALUATED AGAINST
      final Bindings executorBindings = executor.getScriptEngineManager().getBindings();

      createDatabaseWithItems("alpha", 3);
      manager.bindScriptEnginesLive(executor, Set.of("gremlin-lang"));
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isEqualTo("alpha");

      createDatabaseWithItems("graph", 1);
      manager.onDatabaseRegistered("graph");

      // 'g' IS NOT KEPT OVER THE DATABASE IT NO LONGER RESOLVES TO: A SCRIPT REQUEST READS IT LIVE, A LAMBDA REQUEST ASKS FOR IT
      assertThat(executorBindings.get("g")).isNull();
      assertThat(databaseNameOf((TraversalSource) manager.getScriptBinding("g"))).isEqualTo("graph");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isEqualTo("graph");

      // A DATABASE THAT DOES NOT CHANGE WHAT 'g' RESOLVES TO LEAVES IT WHERE IT IS
      createDatabaseWithItems("zeta", 2);
      manager.onDatabaseRegistered("zeta");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isEqualTo("graph");

      // THE DATABASE IS GONE, AND SO IS ITS SOURCE FROM THE BINDINGS: THE NEXT REQUEST FINDS 'g' ON A DATABASE LEFT
      ((DatabaseInternal) getServer(0).getDatabaseForOperator("graph")).getEmbedded().drop();
      getServer(0).removeDatabase("graph");
      manager.onDatabaseUnregistered("graph");

      assertThat(executorBindings.get("g")).isNull();
      assertThat(databaseNameOf(manager.getTraversalSource("g"))).isIn("alpha", "zeta");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isIn("alpha", "zeta");
    } finally {
      executor.close();
    }
  }

  /**
   * A lambda bytecode request asks the manager for the source and then compiles against the executor's bindings, by name. A
   * lookup overtaken by a change of what {@code g} resolves to must still leave {@code g} there, over the current database.
   */
  @Test
  void lookupOvertakenByAChangeOfTargetLeavesTheDefaultSourceInTheBindingsOfTheExecutor() throws Exception {
    ArcadeGraphManager.setServer(getServer(0));
    final ArcadeGraphManager manager = new ArcadeGraphManager(new Settings());
    final GremlinExecutor executor = GremlinExecutor.build().create();
    try {
      final Bindings executorBindings = executor.getScriptEngineManager().getBindings();
      final Bytecode lambda = EmptyGraph.instance().traversal().V().hasLabel("Item").map(Lambda.function("it.get().label()")).asAdmin()
          .getBytecode();

      createDatabaseWithItems("alpha", 3);
      manager.bindScriptEnginesLive(executor, Set.of("gremlin-lang"));
      createDatabaseWithItems("graph", 1);
      manager.onDatabaseRegistered("graph");

      // THE LOOKUP RESOLVED 'g' BEFORE THE REGISTRATION AND PUBLISHES AFTER IT
      final TraversalSource source = manager.getTraversalSource("g", "alpha");
      assertThat(executor.eval(lambda, new SimpleBindings(), "gremlin-groovy", "g").toList()).hasSize(1);
      assertThat(databaseNameOf(source)).isEqualTo("graph");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isEqualTo("graph");

      // THE DATABASE THE LOOKUP RESOLVED TO IS GONE BY THE TIME ITS SOURCE IS ASKED FOR
      assertThat(databaseNameOf(manager.getTraversalSource("g", "gone"))).isEqualTo("graph");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isEqualTo("graph");
    } finally {
      executor.close();
    }
  }

  /**
   * Issue #15377: when the database {@code g} resolves to is itself named {@code g}, the lookup of the default source is no alias
   * mapping, and it used to leave the executor's bindings as they were. After {@code g} had moved to another database and back, the
   * binding taken out when that database was dropped was never put back, so a lambda request could no longer find its source.
   */
  @Test
  void defaultSourceOverADatabaseNamedGIsPublishedAgainAfterMovingAndComingBack() throws Exception {
    ArcadeGraphManager.setServer(getServer(0));
    final ArcadeGraphManager manager = new ArcadeGraphManager(new Settings());
    final GremlinExecutor executor = GremlinExecutor.build().create();
    try {
      final Bindings executorBindings = executor.getScriptEngineManager().getBindings();
      final Bytecode lambda = EmptyGraph.instance().traversal().V().hasLabel("Item").map(Lambda.function("it.get().label()")).asAdmin()
          .getBytecode();

      createDatabaseWithItems("g", 3);
      manager.bindScriptEnginesLive(executor, Set.of("gremlin-lang"));
      assertThat(databaseNameOf(manager.getTraversalSource("g"))).isEqualTo("g");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isEqualTo("g");

      // 'g' NOW RESOLVES TO 'graph'
      createDatabaseWithItems("graph", 1);
      manager.onDatabaseRegistered("graph");
      assertThat(databaseNameOf(manager.getTraversalSource("g"))).isEqualTo("graph");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).isEqualTo("graph");

      // AND BACK TO THE DATABASE NAMED 'g', WHOSE SOURCE IS STILL CACHED
      ((DatabaseInternal) getServer(0).getDatabaseForOperator("graph")).getEmbedded().drop();
      getServer(0).removeDatabase("graph");
      manager.onDatabaseUnregistered("graph");
      assertThat(executorBindings.get("g")).isNull();

      assertThat(databaseNameOf(manager.getTraversalSource("g"))).isEqualTo("g");
      assertThat(databaseNameOf((TraversalSource) executorBindings.get("g"))).as("published again by the lookup").isEqualTo("g");
      assertThat(executor.eval(lambda, new SimpleBindings(), "gremlin-groovy", "g").toList()).hasSize(3);
    } finally {
      executor.close();
    }
  }

  @Test
  void runningRequestIsRegisteredOnTheDatabaseTheDefaultSourceResolvesTo() {
    ArcadeGraphManager.setServer(getServer(0));

    createDatabaseWithItems("alpha", 3);
    assertThat(ArcadeGraphManager.resolveDatabaseName("g")).isEqualTo("alpha");
    assertThat(ArcadeGraphManager.databaseOf(request(Map.of("g", "g")))).isEqualTo("alpha");

    createDatabaseWithItems("graph", 1);
    assertThat(ArcadeGraphManager.resolveDatabaseName("g")).isEqualTo("graph");
    assertThat(ArcadeGraphManager.resolveDatabaseName("alpha")).isEqualTo("alpha");

    assertThat(ArcadeGraphManager.databaseOf(request(Map.of("g", "g")))).isEqualTo("graph");
    assertThat(ArcadeGraphManager.databaseOf(request(Map.of("g", "alpha")))).isEqualTo("alpha");
    assertThat(ArcadeGraphManager.databaseOf(request(Map.of()))).isNull();
  }

  private static RequestMessage request(final Map<String, String> aliases) {
    return RequestMessage.build(Tokens.OPS_EVAL).addArg(Tokens.ARGS_GREMLIN, "g.V().count()").addArg(Tokens.ARGS_ALIASES, aliases)
        .create();
  }

  private void createDatabaseWithItems(final String name, final int items) {
    final Database db = getServer(0).getOrCreateDatabase(name);
    db.command("sql", "CREATE VERTEX TYPE Item").close();
    db.transaction(() -> {
      for (int i = 0; i < items; i++)
        db.newVertex("Item").set("id", i).save();
    });
  }

  private static String databaseNameOf(final TraversalSource source) {
    assertThat(source).isNotNull();
    return ((ArcadeGraph) source.getGraph()).getDatabase().getName();
  }

  private static long itemsOf(final TraversalSource source) {
    return ((GraphTraversalSource) source).V().hasLabel("Item").count().next();
  }
}
