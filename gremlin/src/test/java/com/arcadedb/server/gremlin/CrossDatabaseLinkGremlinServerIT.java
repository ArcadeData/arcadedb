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
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.gremlin.io.ArcadeIoRegistry;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.security.ServerSecurity;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The drivers of the Gremlin Server over linked databases (issue #15819): the ids are strings, that the server reads back as it wrote them.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CrossDatabaseLinkGremlinServerIT extends AbstractGremlinServerIT {
  private static final String TARGET = "gremlinlinktarget";

  private Database target;
  private RID      linked;

  @BeforeEach
  void linkDatabases() {
    final Database source = getServerDatabase(0, getDatabaseName());
    target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    target.command("sql", "CREATE VERTEX TYPE Bike");
    target.command("sql", "CREATE EDGE TYPE Has");
    final RID[] bike = new RID[1];
    target.transaction(() -> {
      bike[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity();
      bike[0].asVertex().newEdge("Has", target.newVertex("Bike").set("name", "wheel").save());
    });
    source.command("sql", "CREATE VERTEX TYPE Purchase");
    source.command("sql", "CREATE EDGE TYPE Contains");
    source.command("sql", "CREATE DATABASE LINK TO " + TARGET);
    linked = DatabaseLinks.newRID(source, TARGET, bike[0]);
    source.transaction(() -> source.newVertex("Purchase").set("name", "o1", "favorite", linked).save().newEdge("Contains", linked));
  }

  @AfterEach
  void dropTarget() {
    if (target != null && target.isOpen())
      ((ServerDatabase) target).getEmbedded().drop();
    getServer(0).removeDatabase(TARGET);
  }

  @Test
  void aDriverFollowsTheLinks() {
    final Cluster cluster = createCluster("root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    try {
      final GraphTraversalSource g = traversal(cluster);
      final Vertex bike = g.V().hasLabel("Purchase").out("Contains").next();
      assertThat(bike.id()).hasToString(linked.toString());
      assertThat(bike.label()).isEqualTo("Bike");
      assertThat(g.V(bike.id()).out("Has").values("name").toList()).containsExactly("wheel");
      assertThat(g.V(bike).in("Contains").values("name").toList()).containsExactly("o1");
      // A RID, IN THE FORMAT OF ARCADEDB
      final Object favorite = g.V().hasLabel("Purchase").values("favorite").next();
      assertThat(favorite).isInstanceOf(RID.class).hasToString(linked.toString());
      assertThat(g.V(favorite).values("name").next()).isEqualTo("bike");
    } finally {
      cluster.close();
    }
  }

  @Test
  void aUserWithoutTheTargetIsRefused() {
    final ServerSecurity security = getServer(0).getSecurity();
    security.createUser(new JSONObject().put("name", "purchaser").put("password", security.encodePassword("purchaserPassword"))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray(new String[] { "admin" }))));
    final Cluster cluster = createCluster("purchaser", "purchaserPassword");
    try {
      final GraphTraversalSource g = traversal(cluster);
      assertThat(g.V().hasLabel("Purchase").values("name").toList()).containsExactly("o1");
      assertThatThrownBy(() -> g.V().hasLabel("Purchase").out("Contains").values("name").toList()).hasStackTraceContaining(TARGET);
      assertThatThrownBy(() -> g.V(linked.toString()).values("name").toList()).hasStackTraceContaining(TARGET);
    } finally {
      cluster.close();
      security.dropUser("purchaser");
    }
  }

  private GraphTraversalSource traversal(final Cluster cluster) {
    return AnonymousTraversalSource.traversal().withRemote(DriverRemoteConnection.using(cluster, getDatabaseName()));
  }

  private Cluster createCluster(final String user, final String password) {
    return Cluster.build().enableSsl(false).addContactPoint("localhost").port(getGremlinPort()).credentials(user, password).serializer(
        new GraphBinaryMessageSerializerV1(new TypeSerializerRegistry.Builder().addRegistry(new ArcadeIoRegistry()))).create();
  }
}
