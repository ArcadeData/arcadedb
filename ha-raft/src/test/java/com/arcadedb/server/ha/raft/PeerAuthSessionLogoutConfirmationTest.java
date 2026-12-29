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
import com.arcadedb.server.TestServerHelper;
import com.sun.net.httpserver.HttpServer;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code PeerAuthSessionQuery.revokeEverywhere}: a logout of a session another member issued is done only when that
 * member answers with a 2xx.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PeerAuthSessionLogoutConfirmationTest {
  private static final long       TIMEOUT_MS = 5_000L;
  // The one entry of the fake's server list: the issuer name "localhost" resolves to it
  private static final RaftPeerId ISSUER     = RaftPeerId.valueOf("localhost_2434");
  private static final String     TOKEN      = "AU-localhost-" + UUID.randomUUID();

  @Test
  void anIssuerThatAnswersWithSuccessCompletesTheLogout() throws Exception {
    try (final Peer issuer = new Peer(204)) {
      assertThat(PeerAuthSessionQuery.revokeEverywhere(raft(issuer.address()), TOKEN, TIMEOUT_MS)).isTrue();
      assertThat(issuer.requests).hasValue(1);
    }
  }

  @Test
  void anyOtherAnswerDoesNotCompleteTheLogout() throws Exception {
    for (final int status : new int[] { 403, 404, 500, 503 })
      try (final Peer issuer = new Peer(status)) {
        assertThat(PeerAuthSessionQuery.revokeEverywhere(raft(issuer.address()), TOKEN, TIMEOUT_MS))
            .as("HTTP %d", status).isFalse();
      }
  }

  @Test
  void anIssuerThatCannotBeReachedDoesNotCompleteTheLogout() throws Exception {
    final String stopped;
    try (final Peer issuer = new Peer(204)) {
      stopped = issuer.address();
    }
    assertThat(PeerAuthSessionQuery.revokeEverywhere(raft(stopped), TOKEN, TIMEOUT_MS)).isFalse();
  }

  @Test
  void anIssuerThatIsNotAMemberAnyMoreNeedsNoConfirmation() throws Exception {
    try (final Peer issuer = new Peer(503)) {
      final FakeRaftHAServer raft = raft(issuer.address());
      raft.committedPeers(List.of(RaftPeer.newBuilder().setId(RaftPeerId.valueOf("self")).build()));

      assertThat(PeerAuthSessionQuery.revokeEverywhere(raft, TOKEN, TIMEOUT_MS)).isTrue();
    }
  }

  private static FakeRaftHAServer raft(final String issuerHttpAddress) {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached(
        TestServerHelper.unstartedServer((String) null, new ContextConfiguration()));
    raft.localPeerId(RaftPeerId.valueOf("self"));
    raft.localHttpAddress("127.0.0.1:2");
    raft.peerHttpAddress(ISSUER, issuerHttpAddress);
    raft.clusterToken("test-token");
    raft.raftGroup(RaftGroup.valueOf(RaftGroupId.randomId(), RaftPeer.newBuilder().setId(ISSUER).build()));
    return raft;
  }

  /** A peer that answers every request with one status. */
  private static final class Peer implements AutoCloseable {
    final AtomicInteger requests = new AtomicInteger();
    private final HttpServer server;

    Peer(final int status) throws IOException {
      server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      server.createContext("/", exchange -> {
        exchange.getRequestBody().readAllBytes();
        requests.incrementAndGet();
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
      });
      server.start();
    }

    String address() {
      return server.getAddress().getAddress().getHostAddress() + ":" + server.getAddress().getPort();
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }
}
