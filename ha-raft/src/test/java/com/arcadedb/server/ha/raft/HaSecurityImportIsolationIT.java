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
import com.arcadedb.server.security.ApiTokenConfiguration;
import com.arcadedb.server.security.SecurityImportIncompleteException;
import com.arcadedb.server.security.ServerSecurity;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Issue #15716: an import whose leader loses its quorum halfway. {@link RaftNetworkPartition#isolateWhenAppending} cuts the leader
 * off as it appends the entry of the users, so the groups are committed, the users are in flight and the API tokens are never
 * submitted, in every run.
 * <p>
 * Apart from {@link HaSecurityExportImportIT} because the leadership moves and the timeouts are short, as in
 * {@link HaSchemaDdlReplicationIsolationIT}.
 *
 * @author Roberto Franchini (r.franchini@arcadedata.com)
 */
@Tag("slow")
class HaSecurityImportIsolationIT extends BaseRaftHATest {
  private static final String IMPORT   = "/api/v1/server/security/import?mode=merge";
  private static final String USER     = "issue15716user";
  private static final String GROUP    = "issue15716group";
  private static final String PASSWORD = "issue15716password";
  private static final String TOKEN    = "at-issue15716-token";
  private static final String ROOT     = basic("root", DEFAULT_PASSWORD_FOR_TESTS);

  private RaftNetworkPartition partition;

  @Override
  protected int getServerCount() {
    // A majority on the far side of the cut
    return 3;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_QUORUM_TIMEOUT, 3_000L);
    config.setValue(GlobalConfiguration.HA_ELECTION_TIMEOUT_MIN, 1_500);
    config.setValue(GlobalConfiguration.HA_ELECTION_TIMEOUT_MAX, 3_000);
  }

  @AfterEach
  void healPartition() {
    if (partition != null)
      partition.close();
    RaftNetworkPartition.resetAll();
  }

  @Test
  @Timeout(240)
  void anImportThatLosesTheQuorumSaysWhatIsInFlightAndTheSameImportCompletesIt() throws Exception {
    final int oldLeader = requireLeaderIndex();
    waitForAllServers();
    final String document = documentWithNewPrincipals(getServer(oldLeader).getSecurity());

    partition = RaftNetworkPartition.isolateWhenAppending(peerIdForIndex(oldLeader), HaSecurityImportIsolationIT::isUsersEntry);
    final HttpResponse<String> incomplete = importOn(oldLeader, document);

    assertThat(partition.isArmed()).as("the leader was cut off by this import").isFalse();
    assertThat(incomplete.statusCode()).as(incomplete.body()).isEqualTo(503);
    final JSONObject answer = new JSONObject(incomplete.body());
    assertThat(answer.getString("exception")).isEqualTo(SecurityImportIncompleteException.class.getName());
    assertThat(answer.getJSONArray("applied").toList()).isEqualTo(List.of("groups"));
    assertThat(answer.getJSONArray("unconfirmed").toList()).isEqualTo(List.of("users"));
    assertThat(answer.getJSONArray("notApplied").toList()).isEqualTo(List.of("API tokens"));
    final ServerSecurity cutOff = getServer(oldLeader).getSecurity();
    assertThat(hasGroup(cutOff)).isTrue();
    assertThat(cutOff.existsUser(USER)).as("the users never reached a quorum").isFalse();
    assertThat(hasToken(cutOff)).isFalse();

    // The other two nodes are a majority and elect a leader. The Raft client of the old one sends the entry there again after the
    // import gave up: healed before that is refused, the users could still commit
    await().atMost(60, TimeUnit.SECONDS).until(() -> leaderOtherThan(oldLeader) >= 0 && partition.droppedClientRequests() > 0);
    partition.close();
    await().atMost(60, TimeUnit.SECONDS).until(() -> !getRaftPlugin(oldLeader).isLeader() && leaderOtherThan(oldLeader) >= 0);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(getServer(i).getSecurity().existsUser(USER)).as("user on server %d before the second import", i).isFalse();

    final HttpResponse<String> completed = importOn(leaderOtherThan(oldLeader), document);

    assertThat(completed.statusCode()).as(completed.body()).isEqualTo(200);
    await().atMost(60, TimeUnit.SECONDS).until(() -> {
      for (int i = 0; i < getServerCount(); i++) {
        final ServerSecurity security = getServer(i).getSecurity();
        if (!hasGroup(security) || !security.existsUser(USER) || !hasToken(security))
          return false;
      }
      return true;
    });
    for (int i = 0; i < getServerCount(); i++) {
      assertThat(statusOf(i, basic(USER, PASSWORD))).as("password login on server %d", i).isEqualTo(200);
      assertThat(statusOf(i, "Bearer " + TOKEN)).as("API token on server %d", i).isEqualTo(200);
    }
  }

  /** The security in force plus one group, one user and one API token no node has. */
  private String documentWithNewPrincipals(final ServerSecurity security) {
    final JSONObject document = security.exportSecurity();
    document.getJSONArray("users").put(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject()));
    document.getJSONObject("groups").getJSONObject("databases").getJSONObject("*").getJSONObject("groups")
        .put(GROUP, new JSONObject());
    document.getJSONObject("apiTokens").getJSONArray("tokens").put(new JSONObject().put("name", "issue15716token")
        .put("tokenHash", ApiTokenConfiguration.hashToken(TOKEN)).put("database", "*").put("permissions", new JSONObject()));
    return document.toString();
  }

  private static boolean hasGroup(final ServerSecurity security) {
    return security.groupsToJSON().getJSONObject("databases").getJSONObject("*").getJSONObject("groups").has(GROUP);
  }

  private static boolean hasToken(final ServerSecurity security) {
    return security.getApiTokenConfiguration().getToken(TOKEN) != null;
  }

  private static boolean isUsersEntry(final ByteString data) {
    return !data.isEmpty() && RaftLogEntryType.fromId(data.byteAt(0)) == RaftLogEntryType.SECURITY_USERS_ENTRY;
  }

  private int leaderOtherThan(final int oldLeader) {
    for (int i = 0; i < getServerCount(); i++)
      if (i != oldLeader && getRaftPlugin(i).isLeader())
        return i;
    return -1;
  }

  private HttpResponse<String> importOn(final int serverIndex, final String document) throws Exception {
    return send(serverIndex, IMPORT, ROOT, HttpRequest.BodyPublishers.ofString(document), "POST");
  }

  private int statusOf(final int serverIndex, final String authorization) throws Exception {
    return send(serverIndex, "/api/v1/databases", authorization, HttpRequest.BodyPublishers.noBody(), "GET").statusCode();
  }

  private HttpResponse<String> send(final int serverIndex, final String path, final String authorization,
      final HttpRequest.BodyPublisher body, final String method) throws Exception {
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(serverIndex, path))).timeout(Duration.ofSeconds(60))
          .header("Authorization", authorization).method(method, body).build(), HttpResponse.BodyHandlers.ofString());
    }
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }
}
