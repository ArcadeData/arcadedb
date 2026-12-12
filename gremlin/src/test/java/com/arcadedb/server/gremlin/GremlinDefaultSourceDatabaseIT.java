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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.gremlin.io.ArcadeIoRegistry;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurity;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.RequestOptions;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.util.function.Lambda;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A request addressed to the traversal source {@code g} runs on the database {@code g} resolves to when the request is made, the
 * one the request is checked against, even when {@code g} was used before a database that changes its target was created.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GremlinDefaultSourceDatabaseIT extends BaseGraphServerTest {
  private static final String USER     = "gremlinDefaultSourceUser";
  private static final String PASSWORD = "gremlinDefaultSourceUser1";
  private static final String GROUP    = "gremlinDefaultSourceReaders";

  private int gremlinPort;

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    gremlinPort = GremlinTestPorts.assign(config);
  }

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GremlinServer:com.arcadedb.server.gremlin.GremlinServerPlugin");
  }

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  @AfterEach
  @Override
  public void endTest() {
    try {
      final ServerSecurity security = getServer(0).getSecurity();
      if (security != null && security.getUser(USER) != null)
        security.dropUser(USER);
    } catch (final Exception e) {
      // IGNORE: THE SERVER MAY ALREADY BE STOPPED
    }
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void scriptOfAUserOfTheDefaultDatabaseRunsOnIt() throws Exception {
    final Cluster root = createCluster("root", DEFAULT_PASSWORD_FOR_TESTS);
    try {
      createDatabaseWithItems("alpha", 3);
      final RequestOptions lang = RequestOptions.build().language("gremlin-lang").create();

      // 'g' IS USED, AND REMEMBERED, WHILE THE ONLY DATABASE IS 'alpha'
      assertThat(root.connect().submit("g.V().hasLabel('Item').count()", lang).all().get().getFirst().getLong()).isEqualTo(3L);

      // THE DATABASE 'g' RESOLVES TO IS NOW 'graph'
      createDatabaseWithItems("graph", 1);
      createUser("graph");

      final Cluster user = createCluster(USER, PASSWORD);
      try {
        final Client client = user.connect();
        assertThat(client.submit("g.V().hasLabel('Item').count()", lang).all().get().getFirst().getLong()).isEqualTo(1L);
        assertThat(root.connect().submit("g.V().hasLabel('Item').count()", lang).all().get().getFirst().getLong()).isEqualTo(1L);
      } finally {
        user.close();
      }
    } finally {
      root.close();
    }
  }

  @Test
  void bytecodeOfAUserOfTheDefaultDatabaseRunsOnIt() {
    final Cluster root = createCluster("root", DEFAULT_PASSWORD_FOR_TESTS);
    try {
      createDatabaseWithItems("alpha", 3);
      final GraphTraversalSource rootSource = AnonymousTraversalSource.traversal().withRemote(DriverRemoteConnection.using(root, "g"));
      assertThat(rootSource.V().hasLabel("Item").count().next()).isEqualTo(3L);

      createDatabaseWithItems("graph", 1);
      createUser("graph");

      final Cluster user = createCluster(USER, PASSWORD);
      try {
        final GraphTraversalSource userSource = AnonymousTraversalSource.traversal().withRemote(DriverRemoteConnection.using(user, "g"));
        assertThat(userSource.V().hasLabel("Item").count().next()).isEqualTo(1L);
        assertThat(rootSource.V().hasLabel("Item").count().next()).isEqualTo(1L);
      } finally {
        user.close();
      }
    } finally {
      root.close();
    }
  }

  @Test
  void lambdaBytecodeRunsOnTheDefaultDatabase() {
    final Cluster root = createCluster("root", DEFAULT_PASSWORD_FOR_TESTS);
    try {
      createDatabaseWithItems("alpha", 3);
      final GraphTraversalSource source = AnonymousTraversalSource.traversal().withRemote(DriverRemoteConnection.using(root, "g"));
      assertThat(source.V().hasLabel("Item").map(Lambda.function("it.get().label()")).toList()).hasSize(3);

      createDatabaseWithItems("graph", 1);

      assertThat(source.V().hasLabel("Item").map(Lambda.function("it.get().label()")).toList()).hasSize(1);
    } finally {
      root.close();
    }
  }

  private void createDatabaseWithItems(final String name, final int items) {
    final Database db = getServer(0).getOrCreateDatabase(name);
    db.command("sql", "CREATE VERTEX TYPE Item").close();
    db.transaction(() -> {
      for (int i = 0; i < items; i++)
        db.newVertex("Item").set("id", i).save();
    });
  }

  private void createUser(final String database) {
    final ServerSecurity security = getServer(0).getSecurity();
    security.saveGroup(database, GROUP, new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))));
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(database, new JSONArray().put(GROUP))));
  }

  private Cluster createCluster(final String user, final String password) {
    return Cluster.build().enableSsl(false).addContactPoint("127.0.0.1").port(gremlinPort).credentials(user, password)
        .serializer(new GraphBinaryMessageSerializerV1(new TypeSerializerRegistry.Builder().addRegistry(new ArcadeIoRegistry()))).create();
  }
}
