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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.utility.FileUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node that left the cluster and is still running does not send requests to the leader in the name of a user, on any of the routes
 * that do so on a member, and starts again once it was added back and holds the user list of the cluster.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Tag("slow")
class HaForwardFromRemovedNodeIT extends BaseRaftHATest {
  private static final String TYPE         = "Ticket";
  private static final String USER         = "clerk";
  private static final String OLD_PASSWORD = "FirstPassword1!";
  private static final String NEW_PASSWORD = "SecondPassword2!";

  private static final String ROOTS        = "./target/removed-node-roots";

  private static final HttpClient HTTP = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(10)).build();

  /** The server that is out of the cluster at the end of the test, and so not compared with the others. */
  private volatile int removedIndex = -1;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected boolean persistentRaftStorage() {
    return true;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_QUORUM, "majority");
    // Each server its own directory for the user file, as in a cluster: the fixture's shared one hands a change to every server
    final String name = config.getValueAsString(GlobalConfiguration.SERVER_NAME);
    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, ROOTS + File.separator + name);
  }

  @BeforeEach
  @Override
  public void beginTest() {
    FileUtils.deleteRecursively(new File(ROOTS));
    super.beginTest();
  }

  @AfterEach
  @Override
  public void endTest() {
    super.endTest();
    FileUtils.deleteRecursively(new File(ROOTS));
  }

  @Override
  protected int[] getServerToCheck() {
    return serversMatching(i -> i != removedIndex && getServer(i) != null && getServer(i).isStarted());
  }

  @Test
  void aNodeThatLeftForwardsNothingInTheNameOfAUser() throws Exception {
    final int leader = prepare();
    final int removed = firstFollowerOf(leader);

    final String clerk = basic(USER, OLD_PASSWORD);
    assertThat(insert(removed, clerk, "member").statusCode()).as("a member forwards the write").isEqualTo(200);
    waitForAllServers();

    leave(removed);
    changePassword(leader);
    assertThat(insert(leader, clerk, "previous password").statusCode()).isIn(401, 403);

    // A login and a read stay local
    final HttpResponse<String> login = post(removed, "/api/v1/login", clerk, "", "application/json");
    assertThat(login.statusCode()).as(login.body()).isEqualTo(200);
    final String session = "Bearer " + new JSONObject(login.body()).getString("token");
    assertThat(command(removed, clerk, "query", "sql", "SELECT FROM " + TYPE).statusCode()).isEqualTo(200);

    assertRefused(insert(removed, clerk, "sql"));
    assertRefused(command(removed, clerk, "command", "sqlscript", "INSERT INTO " + TYPE + " SET via = 'script';"));
    assertRefused(command(removed, clerk, "command", "opencypher", "CREATE (:Label {via: 'cypher'})"));
    assertRefused(command(removed, clerk, "command", "sql", "CREATE DOCUMENT TYPE Added"));
    assertRefused(insert(removed, session, "session"));
    assertRefused(post(removed, "/api/v1/batch/" + getDatabaseName(), clerk,
        "{\"@type\":\"vertex\",\"@class\":\"Node\",\"@id\":\"a\"}\n", "application/x-ndjson"));

    // The session of the node that left is not one of the cluster
    assertThat(command(leader, session, "query", "sql", "SELECT FROM " + TYPE).statusCode()).isIn(401, 403);

    // A server command under a session of this node, where the user is named by the node
    final HttpResponse<String> rootLogin = post(removed, "/api/v1/login", basic("root", DEFAULT_PASSWORD_FOR_TESTS), "",
        "application/json");
    assertThat(rootLogin.statusCode()).isEqualTo(200);
    assertRefused(post(removed, "/api/v1/server/users", "Bearer " + new JSONObject(rootLogin.body()).getString("token"),
        new JSONObject().put("name", "added").put("password", NEW_PASSWORD).put("databases", new JSONObject()).toString(),
        "application/json"));

    for (final int i : getServerToCheck()) {
      waitForReplicationIsCompleted(i);
      final Database db = getServerDatabase(i, getDatabaseName());
      assertThat(count(db)).as("records on server %d", i).isEqualTo(1L);
      assertThat(db.getSchema().existsType("Added")).isFalse();
      assertThat(db.getSchema().existsType("Label")).isFalse();
      assertThat(db.countType("Node", true)).isZero();
      assertThat(security(i).existsUser("added")).isFalse();
    }
  }

  @Test
  void aNodeAddedBackForwardsOnlyForTheUsersOfTheCluster() throws Exception {
    final int leader = prepare();
    final int removed = firstFollowerOf(leader);
    final RaftHAServer removedRaft = getRaftPlugin(removed).getRaftHAServer();
    final String peerId = removedRaft.getLocalPeerId().toString();
    final String address = removedRaft.getRaftGroup().getPeer(removedRaft.getLocalPeerId()).getAddress();

    leave(removed);
    changePassword(leader);

    // Restarted before it is added back, from the storage it left with and on the HTTP port the other nodes know
    getServer(removed).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_INCOMING_PORT,
        String.valueOf(getServerHttpPort(removed)));
    getServer(removed).stop();
    startServer(removed);
    Awaitility.await().atMost(60, TimeUnit.SECONDS)
        .until(() -> getRaftPlugin(removed).getRaftHAServer().isRemovedFromConfiguration());

    // Requests that keep coming while the node goes from outside the cluster to inside it
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicReference<String> accepted = new AtomicReference<>();
    final Thread[] clients = new Thread[4];
    for (int i = 0; i < clients.length; i++) {
      clients[i] = new Thread(() -> {
        // Until this node knows the current password: more failed logins would only lock the user out
        int status = 0;
        while (!stop.get() && status != 401 && status != 403)
          try {
            final HttpResponse<String> response = insert(removed, basic(USER, OLD_PASSWORD), "previous password");
            status = response.statusCode();
            if (status == 200)
              accepted.compareAndSet(null, response.body());
          } catch (final IOException | InterruptedException e) {
            // The server closed the connection: the next request opens another
          }
      }, "client-" + i);
      clients[i].start();
    }
    try {
      // Time for a request to be on its way, whether this node answers it at once or keeps it until there is a leader
      Thread.sleep(1_000);
      final HttpResponse<String> added = post(leader, "/api/v1/cluster/peer", basic("root", DEFAULT_PASSWORD_FOR_TESTS),
          new JSONObject().put("peerId", peerId).put("address", address).toString(), "application/json");
      assertThat(added.statusCode()).as(added.body()).isEqualTo(200);
      removedIndex = -1;

      // Back to work, for the user as the cluster knows it
      Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> {
        for (final Thread client : clients)
          if (client.isAlive())
            return false;
        return true;
      });
      Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
          .until(() -> insert(removed, basic(USER, NEW_PASSWORD), "current password").statusCode() == 200);
    } finally {
      stop.set(true);
      for (final Thread client : clients)
        client.join(60_000);
    }

    assertThat(accepted.get()).as("an answer to the previous password").isNull();
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(count(getServerDatabase(i, getDatabaseName()))).as("records on server %d", i).isEqualTo(1L);
  }

  private int prepare() {
    final int leader = requireLeaderIndex();
    final Database db = getServerDatabase(leader, getDatabaseName());
    db.getSchema().createDocumentType(TYPE);
    db.getSchema().createVertexType("Node");
    security(leader).createUserClusterWide(user(leader, OLD_PASSWORD));
    Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> {
      for (int i = 0; i < getServerCount(); i++)
        if (!security(i).existsUser(USER))
          return false;
      return true;
    });
    waitForAllServers();
    return leader;
  }

  private void changePassword(final int leader) {
    security(leader).updateUserClusterWide(user(leader, NEW_PASSWORD));
  }

  private JSONObject user(final int server, final String password) {
    return new JSONObject().put("name", USER).put("password", security(server).encodePassword(password))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")));
  }

  private void leave(final int index) {
    removedIndex = index;
    final RaftHAServer raft = getRaftPlugin(index).getRaftHAServer();
    raft.leaveCluster(false);
    Awaitility.await("server " + index + " sees that it left").atMost(60, TimeUnit.SECONDS)
        .pollInterval(50, TimeUnit.MILLISECONDS).until(raft::isRemovedFromConfiguration);
  }

  private ServerSecurity security(final int index) {
    return getServer(index).getSecurity();
  }

  private static long count(final Database db) {
    try (final ResultSet rs = db.query("sql", "SELECT count(*) AS cnt FROM " + TYPE)) {
      return rs.next().<Number>getProperty("cnt").longValue();
    }
  }

  private static void assertRefused(final HttpResponse<String> response) {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(503);
    assertThat(response.body()).contains(NeedRetryException.class.getName()).contains("not a member");
  }

  private HttpResponse<String> insert(final int server, final String authorization, final String via) throws IOException, InterruptedException {
    return command(server, authorization, "command", "sql", "INSERT INTO " + TYPE + " SET via = '" + via + "'");
  }

  private HttpResponse<String> command(final int server, final String authorization, final String route, final String language,
      final String text) throws IOException, InterruptedException {
    return post(server, "/api/v1/" + route + "/" + getDatabaseName(), authorization,
        new JSONObject().put("language", language).put("command", text).toString(), "application/json");
  }

  private HttpResponse<String> post(final int server, final String path, final String authorization, final String body,
      final String contentType) throws IOException, InterruptedException {
    return HTTP.send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(server, path))).timeout(Duration.ofSeconds(60))
        .header("Content-Type", contentType).header("Authorization", authorization)
        .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }
}
