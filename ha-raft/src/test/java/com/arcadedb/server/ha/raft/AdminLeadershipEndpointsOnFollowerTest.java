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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.UnstartedHttpServers;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ServerSecurityUser;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.api.AdminApi;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A leadership transfer or step-down asked of a node that is not the leader is refused (HTTP 409) without reaching Ratis.
 */
class AdminLeadershipEndpointsOnFollowerTest {
  // ---- #7134 ----
  // Regression test for issue #7134: the TARGETED leadership-transfer path had no {@code isLeader()} guard,
  // so {@code POST /api/v1/cluster/leader} (with a target) and {@code POST /api/v1/cluster/stepdown} served
  // by a FOLLOWER drove an unrequested leadership change on the real leader - Ratis routes a
  // {@code TransferLeadershipRequest} submitted through a follower's client to the current leader, so the
  // call succeeds rather than failing locally.
  //
  // That is what happens whenever the call goes through a Kubernetes ClusterIP Service instead of directly to
  // the leader pod, since the Service load-balances across every ready endpoint. #4809 added exactly this
  // guard to the no-target path; the targeted one was left open.

  @RegisterExtension
  static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

  private static final String TARGET_PEER = "peer-c_2436";
  private static final String REAL_LEADER = "peer-b_2435";

  // Regression for #7134: a targeted transfer on A follower is refused without reaching ratis
  /**
   * The crux: a follower asked to hand leadership to a specific peer must refuse locally instead of
   * letting Ratis route the request to the leader that never asked for an election.
   */
  @Test
  void aTargetedTransferOnAFollowerIsRefusedWithoutReachingRatis() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.leader(false);
    raft.leaderId(RaftPeerId.valueOf(REAL_LEADER));

    final RaftClusterManager manager = new RaftClusterManager(raft);

    assertThatThrownBy(() -> manager.transferLeadership(TARGET_PEER, 10_000))
        .isInstanceOf(NotTheLeaderRefusalException.class)
        .hasMessageContaining("not the leader")
        .as("the error must name the leader so the caller can retry against the right node")
        .hasMessageContaining(REAL_LEADER);

    // Nothing may be submitted: a request that reaches Ratis is a request the leader acts on.
    assertThat(raft.calls("getClient")).isEmpty();
  }

  // Regression for #7134: a targeted transfer on A follower with no known leader is also refused
  /** The same refusal when no leader is known at all: still nothing to transfer from here. */
  @Test
  void aTargetedTransferOnAFollowerWithNoKnownLeaderIsAlsoRefused() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.leader(false);
    raft.leaderId(null);

    final RaftClusterManager manager = new RaftClusterManager(raft);

    assertThatThrownBy(() -> manager.transferLeadership(TARGET_PEER, 10_000))
        .isInstanceOf(NotTheLeaderRefusalException.class)
        .hasMessageContaining("not the leader");
    assertThat(raft.calls("getClient")).isEmpty();
  }

  // Regression for #7134: the leader still transfers to the requested target
  /** Control: the leader still transfers, or the guard above would have broken the endpoint outright. */
  @Test
  void theLeaderStillTransfersToTheRequestedTarget() throws Exception {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.leader(true);

    final RaftClientReply reply = mock(RaftClientReply.class);
    when(reply.isSuccess()).thenReturn(true);
    final AdminApi admin = mock(AdminApi.class);
    when(admin.transferLeadership(any(RaftPeerId.class), anyLong())).thenReturn(reply);
    final RaftClient client = mock(RaftClient.class);
    when(client.admin()).thenReturn(admin);
    raft.returns("getClient", client);

    final RaftClusterManager manager = new RaftClusterManager(raft);

    assertThatCode(() -> manager.transferLeadership(TARGET_PEER, 10_000)).doesNotThrowAnyException();

    // Ratis gets what is left of the budget, which is below 10_000 as soon as the clock ticks before the call (#16315). No
    // tighter lower bound: a JVM pause makes the value smaller.
    final ArgumentCaptor<Long> timeout = ArgumentCaptor.forClass(Long.class);
    verify(admin).transferLeadership(eq(RaftPeerId.valueOf(TARGET_PEER)), timeout.capture());
    assertThat(timeout.getValue()).as("the transfer timeout").isPositive().isLessThanOrEqualTo(10_000L);
  }

  // Regression for #7134: step down on A node that is not the leader is refused
  /**
   * {@code stepDown()} is the other entry point, and it picks its own target, so the guard has to sit in it
   * too: without one, a step-down sent to a follower selects a peer and transfers on the leader's behalf.
   */
  @Test
  void stepDownOnANodeThatIsNotTheLeaderIsRefused() {
    final RaftHAServer raft = detachedServer();

    assertThatThrownBy(raft::stepDown)
        .isInstanceOf(NotTheLeaderRefusalException.class)
        .hasMessageContaining("not the leader");
  }

  // Regression for #7134: the no target transfer keeps its boolean contract on A follower
  /**
   * The no-target overload keeps the boolean contract #4809 published and
   * {@code HaLeadershipTransferIT.transferOnNonLeaderReturnsFalseWithoutChangingLeader} pins: a Java caller reads {@code false}, not an exception.
   * The endpoint's 409 comes from a guard in the handler instead - see below - so the HTTP contract is uniform
   * without changing what this method promises embedded callers.
   */
  @Test
  void theNoTargetTransferKeepsItsBooleanContractOnAFollower() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.leader(false);
    raft.returns("getClient", mock(RaftClient.class));

    final RaftClusterManager manager = new RaftClusterManager(raft);

    assertThat(manager.transferLeadership(10_000)).isFalse();
  }

  // Regression for #7134: a leader side transfer failure is not reported as A follower refusal
  /**
   * The other half of the 409 contract: a transfer the leader attempted and failed is NOT a follower refusal,
   * and must keep the response it always had. Collapsing the two would tell a caller to reissue the request
   * against the very node that just failed it.
   */
  @Test
  void aLeaderSideTransferFailureIsNotReportedAsAFollowerRefusal() throws Exception {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.fails("transferLeadership", new ConfigurationException("Failed to transfer leadership to " + TARGET_PEER + ": timeout"));

    final PostTransferLeaderHandler handler = new PostTransferLeaderHandler(HTTP_SERVERS.of(TestServerHelper.unstartedServer()), pluginFor(raft));

    assertThatThrownBy(() -> handler.execute(null, rootUser(), new JSONObject().put("peerId", TARGET_PEER)))
        .as("the handler must not swallow a leader-side failure into a 409")
        .isInstanceOf(ConfigurationException.class);
  }

  // Regression for #7134: the step down endpoint answers409 on A follower
  /** The HTTP contract: a follower answers 409 naming the leader, not 200 for an effect that landed elsewhere. */
  @Test
  void theStepDownEndpointAnswers409OnAFollower() throws Exception {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    doThrowNotLeader(raft);

    final ExecutionResponse response = new PostStepDownHandler(HTTP_SERVERS.of(TestServerHelper.unstartedServer()), pluginFor(raft))
        .execute(null, rootUser(), new JSONObject());

    assertThat(response.getCode()).isEqualTo(409);
    assertThat(response.getResponse()).contains(REAL_LEADER);
  }

  // Regression for #7134: the no target transfer endpoint answers409 on A follower
  /**
   * The no-target request through the endpoint, not just through the manager: this is the shape a Kubernetes
   * Service actually delivers - a bare {@code {}} body that lands on whichever pod the load balancer picked.
   */
  @Test
  void theNoTargetTransferEndpointAnswers409OnAFollower() throws Exception {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.leader(false);
    raft.leaderId(RaftPeerId.valueOf(REAL_LEADER));

    final ExecutionResponse response = new PostTransferLeaderHandler(HTTP_SERVERS.of(TestServerHelper.unstartedServer()), pluginFor(raft))
        .execute(null, rootUser(), new JSONObject());

    assertThat(response.getCode()).isEqualTo(409);
    assertThat(response.getResponse()).contains(REAL_LEADER);
    assertThat(raft.calls("transferLeadership")).isEmpty();
  }

  // Regression for #7134: the targeted transfer endpoint answers409 on A follower
  @Test
  void theTargetedTransferEndpointAnswers409OnAFollower() throws Exception {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    doThrowNotLeaderOnTransfer(raft);

    final ExecutionResponse response = new PostTransferLeaderHandler(HTTP_SERVERS.of(TestServerHelper.unstartedServer()), pluginFor(raft))
        .execute(null, rootUser(), new JSONObject().put("peerId", TARGET_PEER));

    assertThat(response.getCode()).isEqualTo(409);
    assertThat(response.getResponse()).contains(REAL_LEADER);
  }

  private static NotTheLeaderRefusalException refusal() {
    return new NotTheLeaderRefusalException("Refusing", RaftPeerId.valueOf(REAL_LEADER));
  }

  private static void doThrowNotLeader(final FakeRaftHAServer raft) {
    raft.fails("stepDown", refusal());
  }

  private static void doThrowNotLeaderOnTransfer(final FakeRaftHAServer raft) {
    raft.fails("transferLeadership", refusal());
  }

  private static RaftHAPlugin pluginFor(final RaftHAServer raft) {
    final RaftHAPlugin plugin = new RaftHAPlugin();
    plugin.setRaftHAServer(raft);
    return plugin;
  }

  private static ServerSecurityUser rootUser() {
    final ServerSecurityUser user = TestServerHelper.securityUser("root");
    return user;
  }

  /** A {@link RaftHAServer} with Ratis never started, so {@code isLeader()} is false the way a follower's is. */
  private static RaftHAServer detachedServer() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.HA_SERVER_LIST, "localhost:2434:2480,localhost:2435:2481,localhost:2436:2482");

    final ArcadeDBServer arcadeServer = TestServerHelper.unstartedServer("ArcadeDB_0");

    return new RaftHAServer(arcadeServer, config);
  }
}
