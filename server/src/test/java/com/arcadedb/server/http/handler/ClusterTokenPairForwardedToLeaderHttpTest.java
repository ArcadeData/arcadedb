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
package com.arcadedb.server.http.handler;

import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.PeerRequest;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15642: a server command authenticated with the cluster token and a forwarded user ran when it was sent to the leader and
 * was answered 401 "Missing forwarded user" when it was sent to a follower. The follower authenticated the caller from the pair
 * and then forwarded the command with the cluster token alone, because the forward named the principal only for the holder of a
 * session token and relayed the {@code Authorization} header, which this caller does not have, in every other case.
 * <p>
 * The request goes through the whole handler of a real server standing as the follower. The leader is a listener that answers
 * the credential of a forward the way {@code AbstractServerHttpHandler} does on a leader: a token with neither a principal nor
 * an {@code Authorization} header is refused.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ClusterTokenPairForwardedToLeaderHttpTest extends BaseGraphServerTest {

  private static final String CLUSTER_TOKEN = "issue15642-cluster-token";
  private static final String COMMAND       = "{\"command\":\"list backups\"}";

  private final AtomicInteger            leaderRequests = new AtomicInteger();
  private final AtomicReference<Headers> leaderHeaders  = new AtomicReference<>();
  private       HttpServer               leader;
  private       HttpClient               client;

  @BeforeEach
  void startTheLeaderStub() throws IOException {
    leader = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 4);
    leader.createContext("/", exchange -> {
      leaderRequests.incrementAndGet();
      final Headers headers = exchange.getRequestHeaders();
      leaderHeaders.set(headers);
      exchange.getRequestBody().readAllBytes();
      final boolean identified = headers.getFirst(PeerRequest.FORWARDED_USER_HEADER) != null
          || headers.getFirst(PeerRequest.FORWARDED_USER_ENCODED_HEADER) != null || headers.getFirst("Authorization") != null;
      final boolean refused = !CLUSTER_TOKEN.equals(headers.getFirst(PeerRequest.CLUSTER_TOKEN_HEADER)) || !identified;
      final byte[] answer = (refused ? "{\"error\":\"Missing forwarded user\"}" : "{\"result\":\"relayed\"}")
          .getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      exchange.sendResponseHeaders(refused ? 401 : 200, answer.length);
      exchange.getResponseBody().write(answer);
      exchange.close();
    });
    leader.start();
    client = HttpClient.newHttpClient();

    getServer(0).setHA(new ReplicaStub("127.0.0.1:" + leader.getAddress().getPort()));
  }

  @AfterEach
  void restoreTheServer() {
    getServer(0).setHA(null);
    leader.stop(0);
    client.close();
  }

  @Test
  void aCommandAuthenticatedByTheClusterTokenPairRunsWhenItIsSentToAFollower() throws Exception {
    final HttpResponse<String> response = send(request().header(PeerRequest.CLUSTER_TOKEN_HEADER, CLUSTER_TOKEN)
        .header(PeerRequest.FORWARDED_USER_HEADER, "root"));

    assertThat(response.body()).contains("relayed");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(leaderRequests.get()).isEqualTo(1);
    assertThat(leaderHeaders.get().getFirst(PeerRequest.CLUSTER_TOKEN_HEADER)).isEqualTo(CLUSTER_TOKEN);
    assertThat(leaderHeaders.get().getFirst(PeerRequest.FORWARDED_USER_HEADER)).isEqualTo("root");
    assertThat(leaderHeaders.get().getFirst("Authorization")).isNull();
    assertThat(leaderHeaders.get().getFirst(LeaderForwardContext.FORWARDED_TO_LEADER_HEADER)).isEqualTo("true");
  }

  /** The principal named in the encoded header is forwarded like the one named in the plain header. */
  @Test
  void aCommandAuthenticatedByTheEncodedFormOfThePairRunsWhenItIsSentToAFollower() throws Exception {
    final String encodedRoot = Base64.getUrlEncoder().withoutPadding().encodeToString("root".getBytes(StandardCharsets.UTF_8));
    final HttpResponse<String> response = send(request().header(PeerRequest.CLUSTER_TOKEN_HEADER, CLUSTER_TOKEN)
        .header(PeerRequest.FORWARDED_USER_ENCODED_HEADER, encodedRoot));

    assertThat(response.body()).contains("relayed");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(leaderHeaders.get().getFirst(PeerRequest.FORWARDED_USER_HEADER)).isEqualTo("root");
    assertThat(leaderHeaders.get().getFirst("Authorization")).isNull();
  }

  /**
   * With the pair and an {@code Authorization} header the follower runs the request as the forwarded user and never reads the
   * header. The forward names that same user: relaying the header would have the leader run the command as someone else.
   */
  @Test
  void thePrincipalOfThePairIsForwardedEvenWhenTheRequestAlsoCarriesAnAuthorizationHeader() throws Exception {
    final HttpResponse<String> response = send(request().header(PeerRequest.CLUSTER_TOKEN_HEADER, CLUSTER_TOKEN)
        .header(PeerRequest.FORWARDED_USER_HEADER, "root")
        .header("Authorization", basic("nobody", "not-a-password")));

    assertThat(response.body()).contains("relayed");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(leaderHeaders.get().getFirst(PeerRequest.FORWARDED_USER_HEADER)).isEqualTo("root");
    assertThat(leaderHeaders.get().getFirst("Authorization")).isNull();
  }

  /** Unchanged: a caller with its own stateless credential is relayed with it, and no principal is named beside it. */
  @Test
  void aBasicCallerIsStillRelayedWithItsOwnCredential() throws Exception {
    final String authorization = basic("root", DEFAULT_PASSWORD_FOR_TESTS);
    final HttpResponse<String> response = send(request().header("Authorization", authorization));

    assertThat(response.body()).contains("relayed");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(leaderHeaders.get().getFirst("Authorization")).isEqualTo(authorization);
    assertThat(leaderHeaders.get().getFirst(PeerRequest.CLUSTER_TOKEN_HEADER)).isEqualTo(CLUSTER_TOKEN);
    assertThat(leaderHeaders.get().getFirst(PeerRequest.FORWARDED_USER_HEADER)).isNull();
    assertThat(leaderHeaders.get().getFirst(PeerRequest.FORWARDED_USER_ENCODED_HEADER)).isNull();
  }

  /** Unchanged: the token alone names nobody, and the follower refuses it itself. */
  @Test
  void theClusterTokenWithoutAPrincipalIsStillRefusedByTheFollower() throws Exception {
    final HttpResponse<String> response = send(request().header(PeerRequest.CLUSTER_TOKEN_HEADER, CLUSTER_TOKEN));

    assertThat(response.statusCode()).isEqualTo(401);
    assertThat(response.body()).contains("Missing forwarded user");
    assertThat(leaderRequests.get()).isZero();
  }

  /** Unchanged: a forwarded user under a token that is not the cluster's is refused, and nothing is relayed. */
  @Test
  void aForwardedUserUnderAWrongTokenIsStillRefusedByTheFollower() throws Exception {
    final HttpResponse<String> response = send(request().header(PeerRequest.CLUSTER_TOKEN_HEADER, "not-the-token")
        .header(PeerRequest.FORWARDED_USER_HEADER, "root"));

    assertThat(response.statusCode()).isEqualTo(401);
    assertThat(leaderRequests.get()).isZero();
  }

  private HttpRequest.Builder request() {
    return HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(0, "/api/v1/server")))
        .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(COMMAND));
  }

  private HttpResponse<String> send(final HttpRequest.Builder builder) throws Exception {
    return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }

  /** The follower the request lands on: it is not the leader, and it knows where the leader is and the token it is relayed with. */
  private static final class ReplicaStub implements HAServerPlugin {
    private final String leaderAddress;

    private ReplicaStub(final String leaderAddress) {
      this.leaderAddress = leaderAddress;
    }

    @Override
    public String getLeaderAddress() {
      return leaderAddress;
    }

    @Override
    public String getClusterToken() {
      return CLUSTER_TOKEN;
    }

    @Override
    public boolean isLeader() {
      return false;
    }

    @Override
    public ELECTION_STATUS getElectionStatus() {
      return ELECTION_STATUS.DONE;
    }

    @Override
    public String getLeaderName() {
      return "leader";
    }

    @Override
    public String getClusterName() {
      return "test";
    }

    @Override
    public Map<String, Object> getStats() {
      return Collections.emptyMap();
    }

    @Override
    public int getConfiguredServers() {
      return 3;
    }

    @Override
    public String getReplicaAddresses() {
      return "";
    }

    @Override
    public void shutdownRemoteServer(final String serverName) {
    }

    @Override
    public void disconnectCluster() {
    }

    @Override
    public void startService() {
    }
  }
}
