/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15716: the export and the import of users, groups and API tokens on real containers, for what an in-process cluster cannot
 * show: a cluster that lost every node, and one whose leader is cut off from every follower. Where a request runs and what each
 * node holds is {@code HaSecurityExportImportIT}'s, in the ha-raft module.
 * <p>
 * An export sent to a follower is answered by the leader, so equal exports would say nothing about the nodes. Each node is asked to
 * authenticate the user and the token instead, which it does with what it holds itself.
 */
class SecurityExportImportScenarioIT extends ContainersTestTemplate {

  private static final String SERVER_LIST       = "arcadedb-0:2434:2480,arcadedb-1:2434:2480,arcadedb-2:2434:2480";
  private static final String EXPORT            = "/api/v1/server/security/export";
  private static final String IMPORT            = "/api/v1/server/security/import";
  private static final String LOST_PASSWORD     = "lostclusterpw1234";
  private static final String ALICE_PASSWORD    = "alicepw1234";
  private static final String ROOT              = basic("root", PASSWORD);
  private static final String LOST_ROOT         = basic("root", LOST_PASSWORD);
  private static final String ALICE             = basic("alice", ALICE_PASSWORD);
  private static final String TYPE              = "Asset";

  /** Between two probes that may be refused: see {@link UserManagementScenarioIT}, five refusals in 30 seconds lock the login. */
  private static final int    PROBE_INTERVAL_SECONDS = 10;

  /** Longer than the leader takes to give up without a quorum, and than the 30 seconds a node gives a forwarded request. */
  private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(120);

  private static final HttpClient HTTP = HttpClient.newBuilder()
      .version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(10))
      .build();

  /** The output of the servers goes with the containers, and a nightly failure cannot be explained without it. */
  @AfterEach
  void dumpLogs(final TestInfo test) {
    dumpContainerLogs(test.getTestMethod().orElseThrow().getName());
  }

  @Test
  @Timeout(value = 15, unit = TimeUnit.MINUTES)
  @DisplayName("Three-node Raft HA: users, groups and API tokens come back on a cluster rebuilt after losing every node")
  void securitySurvivesTheLossOfEveryNode() throws Exception {
    createCluster();
    final List<ServerWrapper> lost = startCluster();
    final ServerWrapper lostLeader = lost.get(leaderOf(lost));
    createDatabaseWithOneRecord(lostLeader);
    final String token = createPrincipals(lostLeader);
    assertUsableOnEveryNode(lost, token, 60);

    // The document holds another password of root than the one the new cluster starts with
    expect(200, send(lostLeader, "PUT", "/api/v1/server/users?name=root", ROOT,
        new JSONObject().put("password", LOST_PASSWORD).toString()));
    final String document = expect(200, send(lostLeader, "GET", EXPORT, LOST_ROOT, null));
    assertThat(namesOf(new JSONObject(document).getJSONArray("users"))).containsExactlyInAnyOrder("root", "alice");

    dumpContainerLogs("securitySurvivesTheLossOfEveryNode-lost");
    stopContainers();
    createCluster();
    final List<ServerWrapper> rebuilt = startCluster();
    final int leader = leaderOf(rebuilt);
    // The databases come back on their own, from their backups
    createDatabaseWithOneRecord(rebuilt.get(leader));
    for (final ServerWrapper server : rebuilt) {
      assertThat(readStatus(server, ALICE)).as("the user before the import on %s", server).isEqualTo(401);
      assertThat(readStatus(server, bearer(token))).as("the token before the import on %s", server).isEqualTo(401);
    }

    final ServerWrapper follower = rebuilt.get((leader + 1) % rebuilt.size());
    // These nodes have no TLS between them, so the hashes are not sent from one to the other
    expect(412, send(follower, "POST", IMPORT + "?mode=replace", ROOT, document));
    final JSONObject imported = new JSONObject(
        expect(200, send(rebuilt.get(leader), "POST", IMPORT + "?mode=replace", ROOT, document)));
    assertThat(imported.getJSONObject("result").getInt("users")).as("alice, and not root").isEqualTo(1);

    assertUsableOnEveryNode(rebuilt, token, 60);
    for (final ServerWrapper server : rebuilt) {
      assertThat(readStatus(server, ROOT)).as("the password of root of the new cluster on %s", server).isEqualTo(200);
      assertThat(readStatus(server, LOST_ROOT)).as("the password of root of the lost cluster on %s", server).isEqualTo(401);
    }
  }

  @Test
  @Timeout(value = 20, unit = TimeUnit.MINUTES)
  @DisplayName("Three-node Raft HA: an import without quorum is never reported as done, and the same import completes it")
  void anImportWithoutQuorumIsCompletedByARetry() throws Exception {
    final List<GenericContainer<?>> nodes = createCluster();
    final List<ServerWrapper> servers = startCluster();
    final int isolated = leaderOf(servers);
    final ServerWrapper isolatedLeader = servers.get(isolated);
    createDatabaseWithOneRecord(isolatedLeader);

    // A document whose user, group and token the cluster does not hold
    final String without = expect(200, send(isolatedLeader, "GET", EXPORT, ROOT, null));
    final String token = createPrincipals(isolatedLeader);
    assertUsableOnEveryNode(servers, token, 60);
    assertThat(holdsReaders(isolatedLeader)).as("the group before it is removed").isTrue();
    final String document = expect(200, send(isolatedLeader, "GET", EXPORT, ROOT, null));
    expect(200, send(isolatedLeader, "POST", IMPORT + "?mode=replace", ROOT, without));
    for (final ServerWrapper server : servers)
      awaitReadStatus(server, bearer(token), 401, 60);

    for (int i = 0; i < nodes.size(); i++)
      if (i != isolated)
        disconnectFromNetwork(nodes.get(i));

    assertNotDone(importWithoutQuorum(isolatedLeader, document));
    // Whatever the answer was: the groups are submitted first, and an entry without a quorum is not in force. The user and the token
    // come after the groups, so they show that the import went no further. The node answers all three from what it holds itself
    assertThat(holdsReaders(isolatedLeader)).as("the group on the isolated node").isFalse();
    assertThat(readStatus(isolatedLeader, ALICE)).as("the user on the isolated node").isEqualTo(401);
    assertThat(readStatus(isolatedLeader, bearer(token))).as("the token on the isolated node").isEqualTo(401);

    for (int i = 0; i < nodes.size(); i++)
      if (i != isolated)
        reconnectToNetwork(nodes.get(i));
    // Not restarted, unlike in the other partition scenarios: these containers keep nothing, the security included
    final List<ServerWrapper> healed = nodes.stream().map(SecurityExportImportScenarioIT::currentAddressOf).toList();
    assertThat(allNodesKnowLeader(healed, 180)).as("every node knows the leader after the partition").isTrue();

    Awaitility.await("the same import is completed").atMost(5, TimeUnit.MINUTES).pollInterval(5, TimeUnit.SECONDS)
        .ignoreExceptionsInstanceOf(IOException.class)
        .untilAsserted(() -> {
          final int leader = findLeaderIndex(healed);
          assertThat(leader).as("Raft leader index").isGreaterThanOrEqualTo(0);
          final HttpResponse<String> answer = send(healed.get(leader), "POST", IMPORT + "?mode=merge", ROOT, document);
          final String described = "Import repeated on node " + leader + ": HTTP " + answer.statusCode() + " " + answer.body();
          logger.info(described);
          // Not an AssertionError, which is tried again: only these two say that the cluster is not ready yet
          if (answer.statusCode() != 200 && answer.statusCode() != 503 && answer.statusCode() != 504)
            throw new IllegalStateException(described);
          assertThat(answer.statusCode()).as(described).isEqualTo(200);
        });

    assertUsableOnEveryNode(healed, token, 120);
  }

  // -----------------------------------------------------------------------------------------------------------

  private List<GenericContainer<?>> createCluster() {
    final List<GenericContainer<?>> nodes = new ArrayList<>(3);
    for (int i = 0; i < 3; i++) {
      final GenericContainer<?> node = createArcadeContainer("arcadedb-" + i, SERVER_LIST, "majority", network);
      // The requests come over plain HTTP from the Docker gateway, not from loopback, which the export and the import always
      // refuse: the test stands for a proxy that terminates TLS, see send(). The hop between two nodes stays unprotected
      node.withEnv("arcadedb.server.apiTokenTrustedProxies", "10.0.0.0/8,172.16.0.0/12,192.168.0.0/16");
      nodes.add(node);
    }
    return nodes;
  }

  /** The leader, once every node knows it: a node still outside the group would only learn later what is created now. */
  private int leaderOf(final List<ServerWrapper> servers) {
    assertThat(allNodesKnowLeader(servers, 60)).as("every node knows the leader").isTrue();
    final int leader = waitForRaftLeader(servers, 60);
    assertThat(leader).as("Raft leader index").isGreaterThanOrEqualTo(0);
    return leader;
  }

  private void createDatabaseWithOneRecord(final ServerWrapper leader) throws Exception {
    expect(200, send(leader, "POST", "/api/v1/server", ROOT, new JSONObject().put("command", "create database " + DATABASE).toString()));
    expect(200, command(leader, ROOT, "CREATE DOCUMENT TYPE " + TYPE));
    expect(200, command(leader, ROOT, "INSERT INTO " + TYPE + " SET name = 'one'"));
  }

  /** Creates the group, which may only read, alice in it, and a token that may only read, which is returned in clear text. */
  private String createPrincipals(final ServerWrapper leader) throws Exception {
    final JSONObject readOnly = new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("readRecord")));
    expect(200, send(leader, "POST", "/api/v1/server/groups", ROOT,
        new JSONObject().put("database", DATABASE).put("name", "readers").put("types", readOnly).toString()));
    expect(201, send(leader, "POST", "/api/v1/server/users", ROOT,
        new JSONObject().put("name", "alice").put("password", ALICE_PASSWORD)
            .put("databases", new JSONObject().put(DATABASE, new JSONArray().put("readers"))).toString()));
    final String minted = expect(201, send(leader, "POST", "/api/v1/server/api-tokens", ROOT,
        new JSONObject().put("name", "reader").put("database", DATABASE)
            .put("permissions", new JSONObject().put("types", readOnly)).toString()));
    return new JSONObject(minted).getJSONObject("result").getString("token");
  }

  /**
   * On every node alice logs in with her password and has the permissions of her group, no more and no less, and the token
   * authenticates. The token is waited for: it is the last of the three documents, so a node that accepts it holds the others.
   */
  private void assertUsableOnEveryNode(final List<ServerWrapper> servers, final String token, final int timeoutSeconds)
      throws Exception {
    for (final ServerWrapper server : servers) {
      awaitReadStatus(server, bearer(token), 200, timeoutSeconds);
      assertThat(readStatus(server, ALICE)).as("alice reads on %s", server).isEqualTo(200);
      final HttpResponse<String> insert = command(server, ALICE, "INSERT INTO " + TYPE + " SET name = 'two'");
      assertThat(insert.statusCode()).as("alice does not write on %s: %s", server, insert.body()).isEqualTo(403);
    }
  }

  /** Whether the node holds the group. Unlike the export, the listing of the groups is not forwarded to the leader. */
  private static boolean holdsReaders(final ServerWrapper server) throws Exception {
    return new JSONObject(expect(200, send(server, "GET", "/api/v1/server/groups", ROOT, null))).getJSONObject("result")
        .getJSONObject("databases").getJSONObject(DATABASE, new JSONObject()).getJSONObject("groups", new JSONObject()).has("readers");
  }

  /** The answer of the import, or {@code null} when none came in time. */
  private HttpResponse<String> importWithoutQuorum(final ServerWrapper server, final String document) throws Exception {
    try {
      final HttpResponse<String> answer = send(server, "POST", IMPORT + "?mode=merge", ROOT, document);
      logger.info("Import without quorum: HTTP {} {}", answer.statusCode(), answer.body());
      return answer;
    } catch (final HttpTimeoutException e) {
      logger.info("Import without quorum: no answer within {}", REQUEST_TIMEOUT);
      return null;
    }
  }

  /**
   * The isolated leader reports the documents itself, with a 503, or steps down first and then answers as a node that cannot reach
   * the leader, without the lists.
   */
  private static void assertNotDone(final HttpResponse<String> answer) {
    if (answer == null)
      return;
    assertThat(answer.statusCode()).as(answer.body()).isIn(503, 504);
    final JSONObject body = new JSONObject(answer.body());
    if (!body.has("applied"))
      return;
    assertThat(body.getJSONArray("applied").toList()).as(answer.body()).isEmpty();
    final List<Object> open = new ArrayList<>(body.getJSONArray("unconfirmed").toList());
    open.addAll(body.getJSONArray("notApplied").toList());
    assertThat(open).as(answer.body()).containsExactlyInAnyOrder("groups", "users", "API tokens");
  }

  /** Read again from Docker: on Linux a container connected again is published on other host ports. */
  private static ServerWrapper currentAddressOf(final GenericContainer<?> container) {
    final Map<ExposedPort, Ports.Binding[]> bindings = container.getDockerClient().inspectContainerCmd(container.getContainerId())
        .exec().getNetworkSettings().getPorts().getBindings();
    return new ServerWrapper(container.getHost(), hostPort(bindings, 2480), hostPort(bindings, 50051));
  }

  private static int hostPort(final Map<ExposedPort, Ports.Binding[]> bindings, final int port) {
    final Ports.Binding[] published = bindings.get(ExposedPort.tcp(port));
    assertThat(published).as("host binding of the container port %d, all bindings: %s", port, bindings.keySet()).isNotEmpty();
    return Integer.parseInt(published[0].getHostPortSpec());
  }

  /** A node that does not answer yet is asked again, as one that gives another answer. */
  private void awaitReadStatus(final ServerWrapper server, final String authorization, final int expected, final int timeoutSeconds) {
    Awaitility.await("HTTP " + expected + " on " + server).atMost(timeoutSeconds, TimeUnit.SECONDS)
        .pollDelay(500, TimeUnit.MILLISECONDS).pollInterval(PROBE_INTERVAL_SECONDS, TimeUnit.SECONDS)
        .ignoreExceptionsInstanceOf(IOException.class)
        .until(() -> readStatus(server, authorization) == expected);
  }

  /** 200 when the node authenticates the caller and lets it read, 401 when it does not know it, 403 when it may not read. */
  private int readStatus(final ServerWrapper server, final String authorization) throws Exception {
    final int status = command(server, authorization, "SELECT FROM " + TYPE).statusCode();
    logger.info("Read probe on {} returned HTTP {}", server, status);
    return status;
  }

  private static HttpResponse<String> command(final ServerWrapper server, final String authorization, final String sql)
      throws Exception {
    return send(server, "POST", "/api/v1/command/" + DATABASE, authorization,
        new JSONObject().put("language", "sql").put("command", sql).toString());
  }

  private static String expect(final int status, final HttpResponse<String> response) {
    assertThat(response.statusCode()).as("%s: %s", response.uri(), response.body()).isEqualTo(status);
    return response.body();
  }

  private static HttpResponse<String> send(final ServerWrapper server, final String method, final String path,
      final String authorization, final String body) throws IOException, InterruptedException {
    return HTTP.send(HttpRequest.newBuilder(URI.create("http://" + server.host() + ":" + server.httpPort() + path))
        .timeout(REQUEST_TIMEOUT)
        .header("Authorization", authorization)
        .header("X-Forwarded-Proto", "https")
        .method(method, body != null ? HttpRequest.BodyPublishers.ofString(body) : HttpRequest.BodyPublishers.noBody())
        .build(), HttpResponse.BodyHandlers.ofString());
  }

  private static List<String> namesOf(final JSONArray users) {
    final List<String> names = new ArrayList<>(users.length());
    for (int i = 0; i < users.length(); i++)
      names.add(users.getJSONObject(i).getString("name"));
    return names;
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes());
  }

  private static String bearer(final String token) {
    return "Bearer " + token;
  }
}
