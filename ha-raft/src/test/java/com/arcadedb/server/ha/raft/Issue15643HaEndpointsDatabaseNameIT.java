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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.PeerRequest;
import org.apache.ratis.protocol.RaftPeerId;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15643: the server accepts a database name with a space, a '#', a ';', a '%', a '+' or a letter outside ASCII in it,
 * creates the database on every node and replicates it. The HA endpoints that take a database name applied a rule of their own,
 * stricter than the server's, and answered 400 for it: such a database could not be verified, resynced on a follower (by an
 * operator or by the leader's order for a stalled replica), accepted, or asked of the peers by a support query, and a follower
 * could never download the copy of one with a letter outside ASCII in its name.
 * <p>
 * The decoy databases {@code a} and {@code x y} are the ones a request addressed wrongly (a name trimmed, cut at a '#' or decoded
 * twice) would land on. Every database holds a number of records of its own, so a request served by the wrong one is told apart
 * by its count.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15643HaEndpointsDatabaseNameIT extends BaseRaftHATest {
  private static final String   TYPE   = "Doc";
  private static final String[] DECOYS = { "a", "x y" };
  private static final String[] NAMES  = { "a b", "a#b", "a;b", "x%20y", "a+b", "caff\u00e8" };

  private static final HttpClient HTTP = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(10)).build();

  private record Answer(int status, String body) {
  }

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_QUORUM, "majority");
  }

  /** The leader verifies the database named against every peer, and a follower answers for it. */
  @Test
  void aDatabaseTheServerAcceptsIsVerified() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createDatabases(leader);
    try {
      for (final String name : NAMES) {
        final Answer onLeader = post(leader, "/api/v1/cluster/verify/" + PeerRequest.pathSegment(name), "{}");
        assertThat(onLeader.status()).as("verify of '%s' on the leader: %s", name, onLeader.body()).isEqualTo(200);
        final JSONObject result = new JSONObject(onLeader.body()).getJSONObject("result");
        assertThat(result.getString("database")).isEqualTo(name);
        // Every peer answered for the same database: one that answered for another holds other files
        final JSONArray peers = result.getJSONArray("peers");
        assertThat(peers.length()).isEqualTo(getServerCount() - 1);
        for (int i = 0; i < peers.length(); i++)
          assertThat(peers.getJSONObject(i).getString("status")).as("peer of '%s': %s", name, peers.getJSONObject(i))
              .isEqualTo("CONSISTENT");
        assertThat(result.getString("overallStatus")).as("verify of '%s'", name).isEqualTo("ALL_CONSISTENT");

        final Answer onFollower = post(follower, "/api/v1/cluster/verify/" + PeerRequest.pathSegment(name), "{}");
        assertThat(onFollower.status()).as("verify of '%s' on a follower: %s", name, onFollower.body()).isEqualTo(200);
        assertThat(new JSONObject(onFollower.body()).has("localChecksums")).isTrue();
      }

      // A name is never trimmed: ' a' is a name of its own, which no node holds, and not the decoy 'a'
      for (final String name : new String[] { " a", "a " }) {
        final Answer answer = post(leader, "/api/v1/cluster/verify/" + PeerRequest.pathSegment(name), "{}");
        assertThat(answer.status()).as("verify of '%s': %s", name, answer.body()).isEqualTo(404);
        assertThat(new JSONObject(answer.body()).getString("error")).isEqualTo("Database '" + name + "' not found");
      }

      // What the server refuses for every database is refused here too
      for (final String name : new String[] { "a..b", "a*b" }) {
        final Answer answer = post(leader, "/api/v1/cluster/verify/" + PeerRequest.pathSegment(name), "{}");
        assertThat(answer.status()).as("verify of '%s': %s", name, answer.body()).isEqualTo(400);
      }
    } finally {
      dropDatabases();
    }
  }

  /**
   * A follower resyncs the database named, on an operator's request and on the leader's order, which downloads its snapshot from
   * the leader; the checksums view of the snapshot route serves it too.
   */
  @Test
  void aDatabaseTheServerAcceptsIsResyncedAndItsSnapshotServed() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createDatabases(leader);
    try {
      final RaftHAServer leaderRaft = getRaftPlugin(leader).getRaftHAServer();
      final String followerHttpAddr = leaderRaft.getPeerHttpAddress(RaftPeerId.valueOf(peerIdForIndex(follower)));
      assertThat(followerHttpAddr).as("the leader must resolve the follower's HTTP address").isNotNull();

      for (final String name : NAMES) {
        // The operator's resync, on the follower
        final Answer resync = post(follower, "/api/v1/cluster/resync/" + PeerRequest.pathSegment(name), "{}");
        assertThat(resync.status()).as("resync of '%s' on the follower: %s", name, resync.body()).isEqualTo(200);
        assertThat(new JSONObject(resync.body()).getString("database")).isEqualTo(name);
        awaitSeededOnFollower(follower, name);

        // The order the leader sends a replica that stalled (PeerChannelRecovery): answered 400 by the follower, every time
        leaderRaft.requestRemoteResync(followerHttpAddr, name, leaderRaft.getClusterToken(), false);
        awaitSeededOnFollower(follower, name);

        final Answer checksums = get(leader, "/api/v1/ha/snapshot/" + PeerRequest.pathSegment(name) + "/checksums");
        assertThat(checksums.status()).as("snapshot checksums of '%s': %s", name, checksums.body()).isEqualTo(200);
      }
      for (final String decoy : DECOYS)
        assertThat(getServerDatabase(follower, decoy).countType(TYPE, true)).as("decoy '%s' on the follower", decoy)
            .isEqualTo(seededRecords(decoy));

      // A name is never trimmed: a resync of ' a' is not carried out on the decoy 'a' and reported done
      for (final String name : new String[] { " a", "a " }) {
        final Answer answer = post(follower, "/api/v1/cluster/resync/" + PeerRequest.pathSegment(name), "{}");
        assertThat(answer.status()).as("resync of '%s' on the follower: %s", name, answer.body()).isNotEqualTo(200);
        assertThat(getServer(follower).existsDatabase(name)).isFalse();
        final Answer snapshot = get(leader, "/api/v1/ha/snapshot/" + PeerRequest.pathSegment(name));
        assertThat(snapshot.status()).as("snapshot of '%s': %s", name, snapshot.body()).isEqualTo(404);
        assertThat(snapshot.body()).isEqualTo("Database '" + name + "' not found");
      }
      assertThat(isDatabaseQuarantined(follower, "a")).isFalse();
      assertThat(getServerDatabase(follower, "a").countType(TYPE, true)).isEqualTo(seededRecords("a"));

      // What could escape the databases directory is refused before a name is resolved
      assertThat(get(leader, "/api/v1/ha/snapshot/" + PeerRequest.pathSegment("a..b")).status()).isEqualTo(400);
      assertThat(get(leader, "/api/v1/ha/snapshot/" + PeerRequest.pathSegment("a*b") + "/checksums").status()).isEqualTo(400);

      // The copies installed keep replicating: a write on the leader reaches them
      for (final String name : NAMES) {
        final Answer insert = post(leader, "/api/v1/command/" + PeerRequest.pathSegment(name),
            new JSONObject().put("language", "sql").put("command", "INSERT INTO " + TYPE + " SET origin = 'after'").toString());
        assertThat(insert.status()).as("insert into '%s' after the resync: %s", name, insert.body()).isEqualTo(200);
      }
      waitForAllServers();
      for (final String name : NAMES)
        assertThat(getServerDatabase(follower, name).countType(TYPE, true)).as("database '%s' on the follower", name)
            .isEqualTo(seededRecords(name) + 1);
    } finally {
      dropDatabases();
    }
  }

  /**
   * The two overrides and the support query reach their own answer for the database named, past the name check: nothing is
   * waiting to be accepted on a healthy cluster, so the answer is "nothing to accept" for THAT database, never "invalid name".
   */
  @Test
  void theAcceptEndpointsAndTheSupportQueryTakeTheDatabaseNamed() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createDatabases(leader);
    try {
      for (final String name : NAMES) {
        final Answer copy = post(leader, "/api/v1/cluster/accept-copy/" + PeerRequest.pathSegment(name), "{}");
        assertThat(copy.status()).as("accept-copy of '%s': %s", name, copy.body()).isEqualTo(404);
        assertThat(new JSONObject(copy.body()).getString("error")).contains("'" + name + "'");

        final Answer diverged = post(leader, "/api/v1/cluster/accept-diverged/" + PeerRequest.pathSegment(name), "{}");
        assertThat(diverged.status()).as("accept-diverged of '%s': %s", name, diverged.body()).isEqualTo(404);
        assertThat(new JSONObject(diverged.body()).getString("error")).contains("'" + name + "'");

        // Each peer counts the records of the database named: a peer asked for another database answers another count
        final Answer query = post(follower, "/api/v1/server/support/peer-query",
            new JSONObject().put("database", name).put("language", "sql").put("statement", "SELECT count(*) AS c FROM " + TYPE)
                .put("nodes", "all").toString());
        assertThat(query.status()).as("support query on '%s': %s", name, query.body()).isEqualTo(200);
        final JSONArray nodes = new JSONObject(query.body()).getJSONArray("nodes");
        assertThat(nodes.length()).isEqualTo(getServerCount() - 1);
        for (int i = 0; i < nodes.length(); i++) {
          final JSONObject node = nodes.getJSONObject(i);
          assertThat(node.getString("status")).as("support query on '%s': %s", name, node).isEqualTo("ok");
          assertThat(node.getJSONArray("records").getJSONObject(0).getLong("c")).as("database '%s' on %s", name,
              node.getString("node")).isEqualTo(seededRecords(name));
        }
      }
    } finally {
      dropDatabases();
    }
  }

  private void awaitSeededOnFollower(final int follower, final String name) {
    Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).ignoreExceptions()
        .untilAsserted(() -> assertThat(getServerDatabase(follower, name).countType(TYPE, true))
            .as("database '%s' on the follower after its resync", name).isEqualTo(seededRecords(name)));
    assertThat(isDatabaseQuarantined(follower, name)).as("database '%s' on the follower", name).isFalse();
  }

  /** The number of records a database is created with: one more for each, so no two databases hold the same number. */
  private static long seededRecords(final String name) {
    for (int i = 0; i < DECOYS.length; i++)
      if (DECOYS[i].equals(name))
        return i + 1;
    for (int i = 0; i < NAMES.length; i++)
      if (NAMES[i].equals(name))
        return DECOYS.length + i + 1;
    throw new IllegalArgumentException(name);
  }

  private void createDatabases(final int leader) throws Exception {
    createDatabases(leader, DECOYS);
    createDatabases(leader, NAMES);
    waitForAllServers();
  }

  private void createDatabases(final int leader, final String[] names) throws Exception {
    for (final String name : names) {
      serverCommand(leader, "create database " + name);
      Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).until(() -> {
        for (int i = 0; i < getServerCount(); i++)
          if (!getServer(i).existsDatabase(name))
            return false;
        return true;
      });

      final String path = "/api/v1/command/" + PeerRequest.pathSegment(name);
      Answer answer = post(leader, path,
          new JSONObject().put("language", "sql").put("command", "CREATE VERTEX TYPE " + TYPE).toString());
      assertThat(answer.status()).as("schema of '%s': %s", name, answer.body()).isEqualTo(200);
      for (long i = 0; i < seededRecords(name); i++) {
        answer = post(leader, path,
            new JSONObject().put("language", "sql").put("command", "INSERT INTO " + TYPE + " SET origin = 'seed'").toString());
        assertThat(answer.status()).as("seed of '%s': %s", name, answer.body()).isEqualTo(200);
      }
    }
  }

  private void dropDatabases() throws Exception {
    final int leader = requireLeaderIndex();
    for (final String[] names : new String[][] { NAMES, DECOYS })
      for (final String name : names)
        if (getServer(leader).existsDatabase(name))
          serverCommand(leader, "drop database " + name);
  }

  private void serverCommand(final int server, final String command) throws Exception {
    final Answer answer = post(server, "/api/v1/server", new JSONObject().put("command", command).toString());
    assertThat(answer.status()).as("'%s' on server %d: %s", command, server, answer.body()).isEqualTo(200);
  }

  private Answer post(final int server, final String path, final String body) throws Exception {
    return send(request(server, path).header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body)).build());
  }

  private Answer get(final int server, final String path) throws Exception {
    return send(request(server, path).GET().build());
  }

  private HttpRequest.Builder request(final int server, final String path) {
    return HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(server, path)))
        .header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .timeout(Duration.ofSeconds(120));
  }

  private static Answer send(final HttpRequest request) throws Exception {
    final HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    return new Answer(response.statusCode(), response.body());
  }
}
