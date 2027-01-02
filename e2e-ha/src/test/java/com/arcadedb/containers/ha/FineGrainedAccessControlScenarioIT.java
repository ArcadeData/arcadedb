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
package com.arcadedb.containers.ha;

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.test.support.ContainersTestTemplate;
import com.arcadedb.test.support.ServerWrapper;
import org.awaitility.Awaitility;
import org.testcontainers.containers.GenericContainer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fine-grained access control on a three-node Raft cluster. The group document is replicated as a whole
 * ({@code SECURITY_GROUPS_ENTRY}) and every node evaluates the rules itself on its own replica of the data, so each node is a
 * separate place for a rule to be missing or stale:
 * <ul>
 *   <li>a group stored through a follower is forwarded to the leader and reaches every node with its privileges;</li>
 *   <li>a restricted member sees the same rows and properties on every node;</li>
 *   <li>a write of a hidden property sent to a follower is refused, and no node stores it;</li>
 *   <li>an edit of the group made on the leader is enforced by every node without a restart.</li>
 * </ul>
 * Replication is awaited through root's view only (the stored group, the user list, the row count), never by probing the member's
 * login, since a probe that races the replication of the user counts as a failed authentication and can lock the member out.
 */
class FineGrainedAccessControlScenarioIT extends ContainersTestTemplate {
  private static final String SERVER_LIST = "arcadedb-0:2434:2480,arcadedb-1:2434:2480,arcadedb-2:2434:2480";
  private static final String DB          = "fgacha";
  private static final String GROUP       = "fgacHaAnalyst";
  private static final String USER        = "fgac-ha-analyst";
  private static final String USER_PW     = "fgacHaPassword1";
  private static final String ROOT_AUTH   = basic("root", PASSWORD);
  private static final String USER_AUTH   = basic(USER, USER_PW);

  private record Response(int status, String body) {
    JSONArray result() {
      assertThat(status).as(body).isEqualTo(200);
      return new JSONObject(body).getJSONArray("result");
    }
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  @DisplayName("Three-node Raft HA: fine-grained rules replicate and are enforced on every node")
  void rulesAreReplicatedAndEnforcedOnEveryNode() throws Exception {
    createArcadeContainer("arcadedb-0", SERVER_LIST, "majority", network);
    createArcadeContainer("arcadedb-1", SERVER_LIST, "majority", network);
    createArcadeContainer("arcadedb-2", SERVER_LIST, "majority", network);
    final List<ServerWrapper> servers = startCluster();

    final int leaderIndex = waitForRaftLeader(servers, 60);
    assertThat(leaderIndex).as("Raft leader index").isGreaterThanOrEqualTo(0);
    waitForAllNodesKnowLeader(servers, 60);
    final ServerWrapper leader = servers.get(leaderIndex);
    final ServerWrapper follower = servers.get((leaderIndex + 1) % servers.size());

    seed(servers, leader, follower);

    for (final ServerWrapper server : servers)
      assertMemberSees(server, List.of("alice", "bob"));

    logger.info("A write of a hidden property sent to a follower");
    final Response refused = send(follower, "POST", "/api/v1/command/" + DB, USER_AUTH,
        new JSONObject().put("language", "sql").put("command", "UPDATE Person SET ssn = '0' WHERE name = 'alice'").toString());
    assertThat(refused.status()).as(refused.body()).isEqualTo(403);
    for (final ServerWrapper server : servers)
      assertThat(rootValue(server, "SELECT ssn AS v FROM Person WHERE name = 'alice'")).as(server.toString()).isEqualTo("111");

    logger.info("Narrowing the group on the leader");
    final JSONArray narrowed = analystPrivileges().put(new JSONObject().put("effect", "deny").put("action", "readRecord")
        .put("where", new JSONObject().put("property", "level").put("operator", "=").put("value", "INTERNAL")));
    assertThat(send(leader, "POST", "/api/v1/server/groups", ROOT_AUTH, group(narrowed).toString()).status()).isEqualTo(200);
    Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(2, TimeUnit.SECONDS).until(() -> {
      for (final ServerWrapper server : servers)
        if (storedPrivilegeCount(server) != narrowed.length())
          return false;
      return true;
    });
    for (final ServerWrapper server : servers)
      assertThat(memberNames(server)).as("member's view on %s after the edit", server).containsExactly("alice");
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  @DisplayName("Three-node Raft HA: a group edit acknowledged before the leader dies survives the failover; an edit with a peer down is refused, then accepted")
  void aGroupEditSurvivesALeaderFailover() throws Exception {
    final GenericContainer<?>[] containers = {
        createArcadeContainer("arcadedb-0", SERVER_LIST, "majority", network),
        createArcadeContainer("arcadedb-1", SERVER_LIST, "majority", network),
        createArcadeContainer("arcadedb-2", SERVER_LIST, "majority", network) };
    final List<ServerWrapper> servers = startCluster();

    final int leaderIndex = waitForRaftLeader(servers, 60);
    assertThat(leaderIndex).as("Raft leader index").isGreaterThanOrEqualTo(0);
    waitForAllNodesKnowLeader(servers, 60);
    final ServerWrapper leader = servers.get(leaderIndex);
    seed(servers, leader, servers.get((leaderIndex + 1) % servers.size()));
    for (final ServerWrapper server : servers)
      assertThat(memberNames(server)).as("member's view on %s before the edit", server).containsExactly("alice", "bob");

    logger.info("Narrowing the group on the leader, then killing the leader as soon as the edit is acknowledged");
    final JSONArray narrowed = analystPrivileges().put(new JSONObject().put("effect", "deny").put("action", "readRecord")
        .put("where", new JSONObject().put("property", "level").put("operator", "=").put("value", "INTERNAL")));
    assertThat(send(leader, "POST", "/api/v1/server/groups", ROOT_AUTH, group(narrowed).toString()).status()).isEqualTo(200);
    containers[leaderIndex].stop();

    final List<ServerWrapper> survivors = new ArrayList<>(servers);
    survivors.remove(leaderIndex);
    waitForRaftLeader(survivors, 60);
    logger.info("Awaiting the acknowledged edit on the survivors");
    Awaitility.await().atMost(90, TimeUnit.SECONDS).pollInterval(2, TimeUnit.SECONDS).until(() -> {
      for (final ServerWrapper server : survivors)
        if (storedPrivilegeCount(server) != narrowed.length())
          return false;
      return true;
    });
    for (final ServerWrapper survivor : survivors)
      assertThat(memberNames(survivor)).as("member's view on %s after the failover", survivor).containsExactly("alice");

    logger.info("A group edit while the old leader is down is refused as a whole, and changes nothing anywhere");
    final ServerWrapper entry = survivors.get(0);
    final Response refused = send(entry, "POST", "/api/v1/server/groups", ROOT_AUTH, group(analystPrivileges()).toString());
    assertThat(refused.status()).as(refused.body()).isEqualTo(409);
    assertThat(refused.body()).contains("ClusterCapabilityNotReadyException").contains("Nothing was submitted");
    for (final ServerWrapper survivor : survivors) {
      assertThat(storedPrivilegeCount(survivor)).as("stored group on %s after the refused edit", survivor).isEqualTo(narrowed.length());
      assertThat(memberNames(survivor)).as("member's view on %s after the refused edit", survivor).containsExactly("alice");
    }

    logger.info("Restarting the old leader: it must take the acknowledged edit from the cluster, not keep what it had stored");
    containers[leaderIndex].start();
    waitForContainerHealthy(containers[leaderIndex], 90);
    final ServerWrapper restarted = new ServerWrapper(containers[leaderIndex]);
    Awaitility.await().atMost(180, TimeUnit.SECONDS).pollInterval(3, TimeUnit.SECONDS).until(
        () -> storedPrivilegeCount(restarted) == narrowed.length() && memberNames(restarted).size() == 1);
    assertMemberSees(restarted, List.of("alice"));

    logger.info("With every peer back, the edit that was refused is accepted and enforced on all three nodes");
    Awaitility.await().atMost(120, TimeUnit.SECONDS).pollInterval(3, TimeUnit.SECONDS).until(() -> {
      final Response relaxed = send(entry, "POST", "/api/v1/server/groups", ROOT_AUTH, group(analystPrivileges()).toString());
      if (relaxed.status() != 200)
        logger.info("Group edit through {} answered {}: {}", entry, relaxed.status(), relaxed.body());
      return relaxed.status() == 200;
    });
    final List<ServerWrapper> everyone = new ArrayList<>(survivors);
    everyone.add(restarted);
    Awaitility.await().atMost(90, TimeUnit.SECONDS).pollInterval(2, TimeUnit.SECONDS).until(() -> {
      for (final ServerWrapper server : everyone)
        if (storedPrivilegeCount(server) != analystPrivileges().length() || memberNames(server).size() != 2)
          return false;
      return true;
    });
    for (final ServerWrapper server : everyone)
      assertMemberSees(server, List.of("alice", "bob"));
  }

  /** The database and data on the leader, the group stored through a follower, the member, awaited on every node. */
  private void seed(final List<ServerWrapper> servers, final ServerWrapper leader, final ServerWrapper follower) {
    logger.info("Creating the database and the data on the leader");
    assertThat(send(leader, "POST", "/api/v1/server", ROOT_AUTH, new JSONObject().put("command", "create database " + DB).toString())
        .status()).isEqualTo(200);
    send(leader, "POST", "/api/v1/command/" + DB, ROOT_AUTH, new JSONObject().put("language", "sqlscript").put("command", """
        CREATE VERTEX TYPE Person;
        CREATE PROPERTY Person.name STRING;
        CREATE PROPERTY Person.secret BOOLEAN;
        CREATE PROPERTY Person.level STRING;
        CREATE PROPERTY Person.ssn STRING;
        CREATE PROPERTY Person.salary INTEGER;
        CREATE VERTEX Person SET name = 'alice', secret = false, level = 'PUBLIC', ssn = '111', salary = 100;
        CREATE VERTEX Person SET name = 'bob', secret = false, level = 'INTERNAL', ssn = '222', salary = 200;
        CREATE VERTEX Person SET name = 'carol', secret = true, level = 'PUBLIC', ssn = '333', salary = 300;
        CREATE VERTEX Person SET name = 'erin', level = 'PUBLIC', ssn = '555', salary = 500;
        """).toString()).result();

    logger.info("Storing the group through a follower, creating the member on the leader");
    final Response saved = send(follower, "POST", "/api/v1/server/groups", ROOT_AUTH, group(analystPrivileges()).toString());
    assertThat(saved.status()).as(saved.body()).isEqualTo(200);
    final JSONObject user = new JSONObject().put("name", USER).put("password", USER_PW)
        .put("databases", new JSONObject().put(DB, new JSONArray().put(GROUP)));
    final Response created = send(leader, "POST", "/api/v1/server/users", ROOT_AUTH, user.toString());
    assertThat(created.status()).as(created.body()).isEqualTo(201);

    logger.info("Awaiting the group, the member and the data on every node");
    Awaitility.await().atMost(90, TimeUnit.SECONDS).pollInterval(2, TimeUnit.SECONDS).until(() -> {
      for (final ServerWrapper server : servers)
        if (storedPrivilegeCount(server) != analystPrivileges().length() || !hasUser(server) || rootCount(server) != 4)
          return false;
      return true;
    });
  }

  private void assertMemberSees(final ServerWrapper server, final List<String> expected) {
    final JSONArray people = send(server, "POST", "/api/v1/query/" + DB, USER_AUTH,
        new JSONObject().put("language", "sql").put("command", "SELECT FROM Person ORDER BY name").toString()).result();
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < people.length(); i++) {
      final JSONObject person = people.getJSONObject(i);
      names.add(person.getString("name"));
      assertThat(person.has("ssn")).as("ssn on %s in %s", server, person).isFalse();
      if ("bob".equals(person.getString("name")))
        assertThat(person.has("salary")).as("bob's salary on %s", server).isFalse();
    }
    assertThat(names).as("member's view on %s", server).containsExactlyElementsOf(expected);

    final JSONArray count = send(server, "POST", "/api/v1/query/" + DB, USER_AUTH,
        new JSONObject().put("language", "opencypher").put("command", "MATCH (p:Person) RETURN count(p) AS c").toString()).result();
    assertThat(count.getJSONObject(0).getLong("c")).as("member's count on %s", server).isEqualTo(expected.size());
  }

  private List<String> memberNames(final ServerWrapper server) {
    final JSONArray people = send(server, "POST", "/api/v1/query/" + DB, USER_AUTH,
        new JSONObject().put("language", "sql").put("command", "SELECT name FROM Person ORDER BY name").toString()).result();
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < people.length(); i++)
      names.add(people.getJSONObject(i).getString("name"));
    return names;
  }

  private static JSONArray analystPrivileges() {
    return new JSONArray()
        .put(new JSONObject().put("effect", "deny").put("action", "readRecord")
            .put("where", new JSONObject().put("property", "secret").put("operator", "=").put("value", true)))
        .put(new JSONObject().put("effect", "deny").put("action", "readProperty").put("properties", new JSONArray().put("ssn")))
        .put(new JSONObject().put("effect", "deny").put("action", "readProperty").put("properties", new JSONArray().put("salary"))
            .put("where", new JSONObject().put("property", "level").put("operator", "=").put("value", "INTERNAL")))
        .put(new JSONObject().put("effect", "deny").put("action", "updateProperty").put("properties", new JSONArray().put("level")));
  }

  private static JSONObject group(final JSONArray privileges) {
    final JSONObject person = new JSONObject()
        .put("access", new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord"))
        .put("privileges", privileges);
    return new JSONObject().put("database", DB).put("name", GROUP).put("resultSetLimit", -1).put("readTimeout", -1)
        .put("access", new JSONArray()).put("types", new JSONObject().put("Person", person));
  }

  /** The number of privileges of the group's Person entry as {@code server} stores it, -1 when it has no such group yet. */
  private int storedPrivilegeCount(final ServerWrapper server) {
    final Response response = send(server, "GET", "/api/v1/server/groups", ROOT_AUTH, null);
    if (response.status() != 200)
      return -1;
    final JSONObject databases = new JSONObject(response.body()).getJSONObject("result").getJSONObject("databases");
    if (!databases.has(DB) || !databases.getJSONObject(DB).getJSONObject("groups").has(GROUP))
      return -1;
    final JSONObject person = databases.getJSONObject(DB).getJSONObject("groups").getJSONObject(GROUP).getJSONObject("types")
        .getJSONObject("Person");
    return person.has("privileges") ? person.getJSONArray("privileges").length() : 0;
  }

  private boolean hasUser(final ServerWrapper server) {
    final Response response = send(server, "GET", "/api/v1/server/users", ROOT_AUTH, null);
    if (response.status() != 200)
      return false;
    final JSONArray users = new JSONObject(response.body()).getJSONArray("result");
    for (int i = 0; i < users.length(); i++)
      if (USER.equals(users.getJSONObject(i).getString("name")))
        return true;
    return false;
  }

  private long rootCount(final ServerWrapper server) {
    final Response response = send(server, "POST", "/api/v1/query/" + DB, ROOT_AUTH,
        new JSONObject().put("language", "sql").put("command", "SELECT count(*) AS c FROM Person").toString());
    return response.status() == 200 ? response.result().getJSONObject(0).getLong("c") : -1;
  }

  private Object rootValue(final ServerWrapper server, final String sql) {
    final JSONArray rows = send(server, "POST", "/api/v1/query/" + DB, ROOT_AUTH,
        new JSONObject().put("language", "sql").put("command", sql).toString()).result();
    return rows.isEmpty() ? null : rows.getJSONObject(0).opt("v");
  }

  private Response send(final ServerWrapper server, final String method, final String path, final String auth, final String body) {
    try {
      final HttpURLConnection connection = (HttpURLConnection) URI.create(
          "http://" + server.host() + ":" + server.httpPort() + path).toURL().openConnection();
      try {
        connection.setRequestMethod(method);
        connection.setRequestProperty("Authorization", auth);
        connection.setConnectTimeout(5_000);
        connection.setReadTimeout(30_000);
        if (body != null) {
          connection.setDoOutput(true);
          connection.setRequestProperty("Content-Type", "application/json");
          connection.getOutputStream().write(body.getBytes(StandardCharsets.UTF_8));
        }
        final int status = connection.getResponseCode();
        final InputStream stream = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        return new Response(status, stream == null ? "" : new String(stream.readAllBytes(), StandardCharsets.UTF_8));
      } finally {
        connection.disconnect();
      }
    } catch (final Exception e) {
      logger.info("{} {} on {}:{} failed: {}", method, path, server.host(), server.httpPort(), e.toString());
      return new Response(-1, e.toString());
    }
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }
}
