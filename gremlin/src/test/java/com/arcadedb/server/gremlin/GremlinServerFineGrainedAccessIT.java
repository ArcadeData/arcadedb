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
import org.apache.tinkerpop.gremlin.driver.Result;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A member whose group carries fine-grained read rules, connected to the Gremlin Server port with its own credentials, sees through
 * Gremlin what it sees through every other surface: the records its rules leave, the properties they do not mask, the relationships
 * between readable records, and no count, neighbour or value of a hidden one. The same traversals under root are the control, so a
 * rule that was never applied cannot pass.
 * <p>
 * {@code Person}: alice and bob are readable, carol is hidden ({@code secret = true}); alice's {@code ssn} is masked. Edges:
 * {@code alice -Knows-> bob}, {@code alice -Knows-> carol}, {@code bob -Knows-> carol}.
 */
class GremlinServerFineGrainedAccessIT extends BaseGraphServerTest {
  private static final String USER     = "gremlinFineGrainedUser";
  private static final String PASSWORD = "gremlinFineGrainedUser1";
  private static final String GROUP    = "gremlinFineGrainedReaders";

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

  private void createPeople(final String database) {
    final Database db = getServer(0).getOrCreateDatabase(database);
    db.command("sql", "CREATE VERTEX TYPE Person").close();
    db.command("sql", "CREATE PROPERTY Person.name STRING").close();
    db.command("sql", "CREATE PROPERTY Person.secret BOOLEAN").close();
    db.command("sql", "CREATE PROPERTY Person.ssn STRING").close();
    db.command("sql", "CREATE EDGE TYPE Knows").close();
    db.transaction(() -> {
      final var alice = db.newVertex("Person").set("name", "alice", "secret", false, "ssn", "111").save();
      final var bob = db.newVertex("Person").set("name", "bob", "secret", false, "ssn", "222").save();
      final var carol = db.newVertex("Person").set("name", "carol", "secret", true, "ssn", "333").save();
      alice.newEdge("Knows", bob);
      alice.newEdge("Knows", carol);
      bob.newEdge("Knows", carol);
    });
  }

  private void createMember(final String database) {
    final ServerSecurity security = getServer(0).getSecurity();
    final JSONArray privileges = new JSONArray()
        .put(new JSONObject().put("effect", "deny").put("action", "readRecord")
            .put("where", new JSONObject().put("property", "secret").put("operator", "=").put("value", true)))
        .put(new JSONObject().put("effect", "deny").put("action", "readProperty").put("properties", new JSONArray().put("ssn")));
    final JSONArray access = new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord");
    security.saveGroup(database, GROUP, new JSONObject().put("access", new JSONArray()).put("types", new JSONObject()
        .put("Person", new JSONObject().put("access", access).put("privileges", privileges))
        .put("Knows", new JSONObject().put("access", access))));
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(database, new JSONArray().put(GROUP))));
  }

  private Cluster cluster(final String user, final String password) {
    return Cluster.build().enableSsl(false).addContactPoint("127.0.0.1").port(gremlinPort).credentials(user, password)
        .serializer(new GraphBinaryMessageSerializerV1(new TypeSerializerRegistry.Builder().addRegistry(new ArcadeIoRegistry()))).create();
  }

  private GraphTraversalSource source(final Cluster cluster, final String database) {
    return AnonymousTraversalSource.traversal().withRemote(DriverRemoteConnection.using(cluster, database));
  }

  @Test
  void aMemberSeesOnlyTheRecordsAndRelationshipsItsRulesLeave() {
    createPeople("people");
    createMember("people");
    final Cluster root = cluster("root", DEFAULT_PASSWORD_FOR_TESTS);
    final Cluster member = cluster(USER, PASSWORD);
    try {
      final GraphTraversalSource asRoot = source(root, "people");
      final GraphTraversalSource asMember = source(member, "people");

      assertThat(asRoot.V().hasLabel("Person").values("name").toList()).containsExactlyInAnyOrder("alice", "bob", "carol");
      assertThat(asMember.V().hasLabel("Person").values("name").toList()).containsExactlyInAnyOrder("alice", "bob");
      assertThat(asMember.V().hasLabel("Person").count().next()).isEqualTo(2L);
      // a hidden record is not found by its own value either
      assertThat(asMember.V().has("Person", "name", "carol").count().next()).isZero();
      assertThat(asMember.V().has("Person", "secret", true).count().next()).isZero();

      // the relationships to a hidden record are hidden with it
      assertThat(asRoot.V().has("Person", "name", "alice").out("Knows").values("name").toList()).containsExactlyInAnyOrder("bob", "carol");
      assertThat(asMember.V().has("Person", "name", "alice").out("Knows").values("name").toList()).containsExactly("bob");
      assertThat(asMember.V().has("Person", "name", "bob").out("Knows").count().next()).isZero();
      assertThat(asMember.V().has("Person", "name", "alice").outE("Knows").count().next()).isEqualTo(1L);
      assertThat(asMember.E().hasLabel("Knows").count().next()).isEqualTo(1L);
      assertThat(asRoot.E().hasLabel("Knows").count().next()).isEqualTo(3L);
    } finally {
      member.close();
      root.close();
    }
  }

  @Test
  void aMaskedPropertyIsNotInAnyTraversalTheMemberRuns() {
    createPeople("peoplemask");
    createMember("peoplemask");
    final Cluster root = cluster("root", DEFAULT_PASSWORD_FOR_TESTS);
    final Cluster member = cluster(USER, PASSWORD);
    try {
      assertThat(source(root, "peoplemask").V().has("Person", "name", "alice").values("ssn").toList()).containsExactly("111");

      final GraphTraversalSource asMember = source(member, "peoplemask");
      assertThat(asMember.V().has("Person", "name", "alice").values("ssn").toList()).isEmpty();
      assertThat(asMember.V().has("Person", "name", "alice").valueMap("name", "ssn").next()).containsKey("name").doesNotContainKey("ssn");
      // asking for a vertex by the masked value finds nothing: the value is not a way to learn which record holds it
      assertThat(asMember.V().has("Person", "ssn", "222").count().next()).isZero();
    } finally {
      member.close();
      root.close();
    }
  }

  @Test
  void aScriptOfTheMemberIsJudgedLikeATraversal() throws Exception {
    // 'graph' is the database the traversal source g stands for
    createPeople("graph");
    createMember("graph");
    final Cluster member = cluster(USER, PASSWORD);
    try {
      final RequestOptions lang = RequestOptions.build().language("gremlin-lang").create();
      final Client client = member.connect();
      final List<Result> rows = client.submit("g.V().hasLabel('Person').values('name')", lang).all().get();
      assertThat(rows).extracting(r -> r.getString()).containsExactlyInAnyOrder("alice", "bob");
      assertThat(client.submit("g.E().hasLabel('Knows').count()", lang).all().get().getFirst().getLong()).isEqualTo(1L);
    } finally {
      member.close();
    }
  }
}
