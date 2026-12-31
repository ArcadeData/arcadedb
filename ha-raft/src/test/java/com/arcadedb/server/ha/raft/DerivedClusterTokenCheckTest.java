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
package com.arcadedb.server.ha.raft;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ForwardedRequestIdContext;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.IdempotencyCache;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A cluster token derived from the configured root password is accepted only while that password is the root user's, on every
 * node, and only once every node of the cluster advertises that it applies this rule
 * ({@link PeerCapabilities#DERIVED_TOKEN_CHECK}). Two nodes with no explicit token; the "older" node is built with
 * {@link RaftHAServer#setAdvertisedCapabilities}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DerivedClusterTokenCheckTest extends BaseRaftHATest {

  private static final String     NEW_PASSWORD = "another-password-for-root";
  private static final HttpClient HTTP         = HttpClient.newBuilder()
      .version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(10))
      .build();

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Override
  protected boolean persistentRaftStorage() {
    return true;
  }

  @Override
  protected void populateDatabase() {
  }

  @Test
  @Timeout(240)
  void aDerivedTokenIsAcceptedWhileTheConfiguredPasswordIsTheRootUsers() throws Exception {
    final String token = raft(0).getClusterToken();
    assertThat(raft(1).getClusterToken()).as("both nodes derive the same token").isEqualTo(token);
    for (int i = 0; i < getServerCount(); i++)
      awaitRuleKnownToApplyEverywhere(i);
    assertAccepted(token, 200);

    setRootPassword(NEW_PASSWORD);
    assertAccepted(token, 401);

    // The endpoint the nodes negotiate on still answers, with nothing about the other nodes and never a recorded answer
    for (int i = 0; i < getServerCount(); i++) {
      final HttpServer http = getServer(i).getHttpServer();
      final String key = "a1b2c3d4".repeat(8);
      http.getIdempotencyCache().complete(key, http.getIdempotencyCache().reserve(key), 200, "{\"recorded\":true}", null, "root");
      final HttpResponse<String> answer = send(i, "/api/v1/cluster/capabilities", token, "",
          ForwardedRequestIdContext.CLIENT_KEY_HEADER, key, IdempotencyCache.HEADER_REQUEST_ID, "a-request-id");
      assertThat(answer.statusCode()).as("body: %s", answer.body()).isEqualTo(200);
      final JSONObject json = new JSONObject(answer.body());
      assertThat(json.getJSONArray("capabilities").toList()).contains(PeerCapabilities.DERIVED_TOKEN_CHECK);
      assertThat(json.has(PostCapabilitiesHandler.PEER_HTTP_ADDRESSES)).isFalse();
    }

    // The configured password is the root user's again: nothing to restart
    setRootPassword(BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    assertAccepted(token, 200);

    // A restarted node goes by what it knew, before it has asked its peer again
    setRootPassword(NEW_PASSWORD);
    final int follower = firstFollowerOf(requireLeaderIndex());
    restartServer(follower);
    assertThat(RaftStorageFiles.derivedTokenCheckFile(raft(follower).getRaftStorageDir())).exists();
    assertThat(raft(follower).getClusterToken()).isEqualTo(token);
    assertAccepted(token, 401);
  }

  @Test
  @Timeout(240)
  void theRuleWaitsForEveryNodeToAdvertiseIt() throws Exception {
    final String token = raft(0).getClusterToken();
    final int older = firstFollowerOf(requireLeaderIndex());
    final Set<String> withoutTheRule = new HashSet<>(PeerCapabilities.LOCAL);
    withoutTheRule.remove(PeerCapabilities.DERIVED_TOKEN_CHECK);
    raft(older).setAdvertisedCapabilities(withoutTheRule);
    for (int i = 0; i < getServerCount(); i++) {
      raft(i).refreshPeerCapabilities();
      raft(i).reviewClusterToken();
      assertThat(RaftStorageFiles.derivedTokenCheckFile(raft(i).getRaftStorageDir())).doesNotExist();
    }

    setRootPassword(NEW_PASSWORD);
    assertAccepted(token, 200);

    // The last node is upgraded: both nodes learn it from each other although one of them applies the rule first
    raft(older).setAdvertisedCapabilities(PeerCapabilities.LOCAL);
    for (int i = 0; i < getServerCount(); i++)
      awaitRuleKnownToApplyEverywhere(i);
    assertAccepted(token, 401);
  }

  private void awaitRuleKnownToApplyEverywhere(final int serverIndex) {
    await().atMost(60, TimeUnit.SECONDS).pollInterval(250, TimeUnit.MILLISECONDS)
        .until(() -> RaftStorageFiles.derivedTokenCheckFile(raft(serverIndex).getRaftStorageDir()).exists());
  }

  private void setRootPassword(final String password) {
    final ServerSecurity security = getServer(requireLeaderIndex()).getSecurity();
    final JSONObject root = security.getUser("root").toJSON().copy();
    root.put("password", security.encodePassword(password));
    security.updateUserClusterWide(root);
    for (int i = 0; i < getServerCount(); i++) {
      final ServerSecurity peer = getServer(i).getSecurity();
      await().atMost(30, TimeUnit.SECONDS).until(() -> peer.passwordMatch(password, peer.getUser("root").getPassword()));
    }
  }

  private void assertAccepted(final String token, final int expectedStatus) throws Exception {
    for (int i = 0; i < getServerCount(); i++) {
      final HttpResponse<String> command = send(i, "/api/v1/query/" + getDatabaseName(), token,
          "{\"language\":\"sql\",\"command\":\"SELECT 1\"}");
      assertThat(command.statusCode()).as("command on server %d: %s", i, command.body()).isEqualTo(expectedStatus);

      final HttpResponse<String> snapshot = send(i, "/api/v1/ha/snapshot/" + getDatabaseName(), token, null);
      assertThat(snapshot.statusCode()).as("snapshot on server %d", i).isEqualTo(expectedStatus);
    }
  }

  private HttpResponse<String> send(final int serverIndex, final String path, final String token, final String body,
      final String... headers) throws Exception {
    final HttpRequest.Builder request = HttpRequest.newBuilder()
        .uri(URI.create(getServerHttpUrl(serverIndex, path)))
        .timeout(Duration.ofSeconds(60))
        .header("Content-Type", "application/json")
        .header(PeerRequest.CLUSTER_TOKEN_HEADER, token)
        .header(PeerRequest.FORWARDED_USER_HEADER, "root");
    for (int i = 0; i < headers.length; i += 2)
      request.header(headers[i], headers[i + 1]);
    if (body != null)
      request.POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
    return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.ISO_8859_1));
  }

  private RaftHAServer raft(final int serverIndex) {
    return getRaftPlugin(serverIndex).getRaftHAServer();
  }
}
