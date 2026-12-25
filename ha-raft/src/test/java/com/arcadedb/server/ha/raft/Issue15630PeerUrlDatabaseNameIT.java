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
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.PeerRequest;
import org.apache.ratis.protocol.RaftPeerId;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15630: every request one node sends another about a database names it in the URL path, and the name went there as it is
 * (or encoded as a query string, where a space is a plus sign). The server accepts a database name with a space, a '#', a ';' or a
 * '%' in it, so such a request failed, or was served by the peer for ANOTHER database: {@code a#b} reached {@code a}, {@code x%20y}
 * reached {@code x y} and {@code a b} made a URL no request can be built from.
 * <p>
 * The decoy databases {@code a} and {@code x y} are the ones a wrongly addressed request would land on. Every
 * database holds a number of records of its own, so a request served by the wrong one is told apart by its count.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15630PeerUrlDatabaseNameIT extends BaseRaftHATest {
  private static final String   TYPE   = "Doc";
  private static final String[] DECOYS = { "a", "x y" };
  private static final String[] NAMES  = { "a b", "a#b", "a;b", "x%20y" };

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

  /** A write a follower forwards to the leader, as a command and as a batch, is applied to the database the client named. */
  @Test
  void aCommandAndABatchSentToAFollowerReachTheDatabaseNamed() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createDatabases(leader);
    try {
      for (final String name : NAMES) {
        final Answer command = post(follower, "/api/v1/command/" + PeerRequest.pathSegment(name), "application/json",
            new JSONObject().put("language", "sql").put("command", "INSERT INTO " + TYPE + " SET origin = :n")
                .put("params", new JSONObject().put("n", name)).toString());
        assertThat(command.status()).as("command for '%s' through the follower: %s", name, command.body()).isEqualTo(200);

        final Answer batch = post(follower, "/api/v1/batch/" + PeerRequest.pathSegment(name), "application/x-ndjson",
            "{\"@type\":\"vertex\",\"@class\":\"" + TYPE + "\",\"@id\":\"n0\",\"origin\":\"batch\"}\n"
                + "{\"@type\":\"vertex\",\"@class\":\"" + TYPE + "\",\"@id\":\"n1\",\"origin\":\"batch\"}\n");
        assertThat(batch.status()).as("batch for '%s' through the follower: %s", name, batch.body()).isEqualTo(200);
        assertThat(new JSONObject(batch.body()).getInt("verticesCreated")).isEqualTo(2);
      }
      waitForAllServers();

      for (int server = 0; server < getServerCount(); server++) {
        for (final String name : NAMES)
          assertThat(getServerDatabase(server, name).countType(TYPE, true)).as("database '%s' on server %d", name, server)
              .isEqualTo(seededRecords(name) + 3);
        for (final String decoy : DECOYS)
          assertThat(getServerDatabase(server, decoy).countType(TYPE, true)).as("decoy '%s' on server %d", decoy, server)
              .isEqualTo(seededRecords(decoy));
      }
    } finally {
      dropDatabases();
    }
  }

  /**
   * The copy a follower downloads from the leader to replace its own is the one of the database it asked for. Written into the
   * path as it is, {@code a#b} downloaded the files of {@code a} and installed them under the name {@code a#b}.
   */
  @Test
  void aFollowerDownloadsTheSnapshotOfTheDatabaseNamed() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createDatabases(leader);
    try {
      final ArcadeStateMachine followerStateMachine = getRaftPlugin(follower).getRaftHAServer().getStateMachine();
      for (final String name : NAMES) {
        // What POST /api/v1/cluster/resync/{database} runs on the follower
        followerStateMachine.resyncDatabaseFromLeader(name);

        Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).ignoreExceptions()
            .untilAsserted(() -> assertThat(getServerDatabase(follower, name).countType(TYPE, true))
                .as("database '%s' on the follower after its resync", name).isEqualTo(seededRecords(name)));
        assertThat(isDatabaseQuarantined(follower, name)).as("database '%s' on the follower", name).isFalse();
      }
      for (final String decoy : DECOYS)
        assertThat(getServerDatabase(follower, decoy).countType(TYPE, true)).as("decoy '%s' on the follower", decoy)
            .isEqualTo(seededRecords(decoy));

      // The leader's order to resync a database names it exactly. ' a' must not be trimmed into the decoy 'a', whose copy
      // would be replaced with the order reported as done
      final RaftHAServer leaderRaft = getRaftPlugin(leader).getRaftHAServer();
      final String followerHttpAddr = leaderRaft.getPeerHttpAddress(RaftPeerId.valueOf(peerIdForIndex(follower)));
      assertThat(followerHttpAddr).as("the leader must resolve the follower's HTTP address").isNotNull();
      // The order for a name with a space in it is carried out since issue #15643: the endpoint serves every name the server
      // accepts (Issue15643HaEndpointsDatabaseNameIT)
      leaderRaft.requestRemoteResync(followerHttpAddr, "a b", leaderRaft.getClusterToken(), false);
      for (final String name : new String[] { " a", "a " }) {
        // The follower takes the name as it is, whoever sends it: no node holds ' a', so nothing is resynced
        final Answer refused = post(follower, "/api/v1/cluster/resync/" + PeerRequest.pathSegment(name), "application/json", "{}");
        assertThat(refused.status()).as("resync of '%s' on the follower: %s", name, refused.body()).isNotEqualTo(200);
        assertThat(getServer(follower).existsDatabase(name)).isFalse();
        // And the leader does not send it: a follower of a release that trims the name would resync the decoy
        assertThatThrownBy(() -> leaderRaft.requestRemoteResync(followerHttpAddr, name, leaderRaft.getClusterToken(), false))
            .as("resync order for '%s'", name).isInstanceOf(IOException.class).hasMessageContaining("not sent");
      }
      assertThat(isDatabaseQuarantined(follower, "a")).isFalse();
      assertThat(getServerDatabase(follower, "a").countType(TYPE, true)).isEqualTo(seededRecords("a"));

      // The copies installed keep replicating: a write on the leader reaches them
      for (final String name : NAMES) {
        final Answer insert = post(leader, "/api/v1/command/" + PeerRequest.pathSegment(name), "application/json",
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
      Answer answer = post(leader, path, "application/json",
          new JSONObject().put("language", "sql").put("command", "CREATE VERTEX TYPE " + TYPE).toString());
      assertThat(answer.status()).as("schema of '%s': %s", name, answer.body()).isEqualTo(200);
      for (long i = 0; i < seededRecords(name); i++) {
        answer = post(leader, path, "application/json",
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
    final Answer answer = post(server, "/api/v1/server", "application/json", new JSONObject().put("command", command).toString());
    assertThat(answer.status()).as("'%s' on server %d: %s", command, server, answer.body()).isEqualTo(200);
  }

  private Answer post(final int server, final String path, final String contentType, final String body) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(server, path)))
        .header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", contentType)
        .timeout(Duration.ofSeconds(120))
        .POST(HttpRequest.BodyPublishers.ofString(body)).build();
    final HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    return new Answer(response.statusCode(), response.body());
  }
}
