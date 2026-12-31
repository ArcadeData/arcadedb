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

import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.api.AdminApi;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #15637: a targeted leadership transfer ({@code POST /api/v1/cluster/leader} with a
 * {@code peerId}) was sent to Ratis whatever this leader knew about the target. Every automatic hand-off screens the
 * peers it picks; the one an operator names was never looked at, so a transfer to a peer that had not answered since
 * a rolling restart stayed pending for its whole timeout, or deposed the leader for a target that could not win.
 * <p>
 * The target must now be a follower this leader has proof it reaches, and a refusal sends nothing to Ratis.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15637TargetedTransferScreeningTest {
  private static final RaftPeerId SELF = RaftPeerId.valueOf("peer-a_2434");
  private static final RaftPeerId B    = RaftPeerId.valueOf("peer-b_2435");
  private static final RaftPeerId C    = RaftPeerId.valueOf("peer-c_2436");

  private FakeRaftHAServer       raft;
  private final List<RaftPeerId> transfersSent = Collections.synchronizedList(new ArrayList<>());

  @BeforeEach
  void setUp() {
    raft = FakeRaftHAServer.detached();
    raft.returns("getClient", clientRecordingTransfers());
    raft.localPeerId(SELF);
    raft.leader(true);
    raft.leaderId(SELF);
    raft.returns("getLivePeers", List.of(peer(SELF), peer(B), peer(C)));
  }

  /** The defect: a peer that has not answered this leader is refused, and Ratis is asked nothing. */
  @Test
  void aTargetThisLeaderDoesNotReachIsRefusedBeforeAnythingIsSent() {
    raft.returns("followerContactPeers", Set.of(B.toString()));

    assertThatThrownBy(() -> manager().transferLeadershipToNamedPeer(C.toString(), 30_000))
        .isInstanceOf(LeadershipTransferTargetUnreachableException.class)
        .hasMessageContaining(C.toString())
        .hasMessageContaining("still the leader");

    assertThat(transfersSent).as("no transfer may reach Ratis: it would hold every write refused, or depose this leader")
        .isEmpty();
  }

  /** A peer that is not a member at all has no follower record either: the same refusal. */
  @Test
  void aTargetThatIsNotAFollowerIsRefused() {
    raft.returns("followerContactPeers", Set.of(B.toString(), C.toString()));

    assertThatThrownBy(() -> manager().transferLeadershipToNamedPeer("peer-z_9999", 30_000))
        .isInstanceOf(LeadershipTransferTargetUnreachableException.class);
    assertThat(transfersSent).isEmpty();
  }

  /** The healthy case is unchanged: a follower that answers is handed the leadership. */
  @Test
  void aTargetThisLeaderReachesIsHandedTheLeadership() {
    raft.returns("followerContactPeers", Set.of(B.toString(), C.toString()));

    assertThatCode(() -> manager().transferLeadershipToNamedPeer(C.toString(), 30_000)).doesNotThrowAnyException();
    assertThat(transfersSent).containsExactly(C);
  }

  /**
   * Right after a restart or a channel reset a follower qualifies within a heartbeat: the transfer waits for it rather
   * than refusing a request that is about to be valid.
   */
  @Test
  void aTargetThatAnswersDuringTheWaitIsHandedTheLeadership() {
    final AtomicInteger looks = new AtomicInteger();
    raft.on("followerContactPeers", args -> looks.incrementAndGet() < 3 ? Set.of() : Set.of(C.toString()));

    final RaftClusterManager manager = new RaftClusterManager(raft);
    manager.leaderConfirmGraceMs = 100;
    manager.targetContactWaitMs = 30_000;
    assertThatCode(() -> manager.transferLeadershipToNamedPeer(C.toString(), 30_000)).doesNotThrowAnyException();

    assertThat(looks.get()).isEqualTo(3);
    assertThat(transfersSent).containsExactly(C);
  }

  /** Leadership lost while waiting for the target is the wrong-node refusal, not a verdict on the target. */
  @Test
  void leadershipLostDuringTheWaitIsReportedAsNotTheLeader() {
    raft.on("followerContactPeers", args -> {
      raft.leader(false);
      return Set.of();
    });

    assertThatThrownBy(() -> manager().transferLeadershipToNamedPeer(C.toString(), 30_000))
        .isInstanceOf(NotTheLeaderRefusalException.class);
    assertThat(transfersSent).isEmpty();
  }

  /**
   * An interrupt of the caller ends the wait with the same refusal - nothing sent, still the leader, worth sending
   * again - but says what happened: nothing was learnt about the target, so the message must not report it as a peer
   * this leader does not reach. The interrupt is kept for the caller.
   */
  @Test
  void anInterruptedWaitIsNotReportedAsAnUnreachableTarget() {
    raft.returns("followerContactPeers", Set.of());

    final RaftClusterManager manager = new RaftClusterManager(raft);
    manager.leaderConfirmGraceMs = 100;
    manager.targetContactWaitMs = 30_000;
    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(() -> manager.transferLeadershipToNamedPeer(C.toString(), 30_000))
          .isInstanceOf(LeadershipTransferTargetUnreachableException.class)
          .hasMessageContaining(C.toString())
          .hasMessageContaining("interrupted")
          .hasMessageContaining("still the leader")
          .hasMessageNotContaining("not a follower this leader has heard from")
          .hasCauseInstanceOf(InterruptedException.class);
      assertThat(Thread.currentThread().isInterrupted()).as("the interrupt is restored for the caller").isTrue();
    } finally {
      Thread.interrupted();
    }
    assertThat(transfersSent).isEmpty();
  }

  /**
   * The no-target hand-off screens its candidates itself, and more strictly ({@link RaftHAServer#handoffReachablePeers()}):
   * it is not held to a second look at the contact, which could only disagree with the first by a race.
   */
  @Test
  void theCandidatesOfTheNoTargetHandOffAreNotScreenedTwice() {
    raft.returns("handoffReachablePeers", Set.of(B.toString()));
    raft.returns("followerContactPeers", Set.of());

    assertThat(manager().transferLeadership(10_000)).isTrue();
    assertThat(transfersSent).containsExactly(B);
    assertThat(raft.calls("followerContactPeers")).isEmpty();
  }

  private RaftClusterManager manager() {
    final RaftClusterManager manager = new RaftClusterManager(raft);
    manager.leaderConfirmGraceMs = 100;
    manager.targetContactWaitMs = 150;
    return manager;
  }

  /** A Raft client whose only working call is a targeted transfer, which it records and answers with success. */
  private RaftClient clientRecordingTransfers() {
    final RaftGroupId groupId = RaftGroupId.randomId();
    final ClientId clientId = ClientId.randomId();
    final AdminApi admin = (AdminApi) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { AdminApi.class },
        (proxy, method, args) -> {
          if (!"transferLeadership".equals(method.getName()))
            throw new UnsupportedOperationException(method.getName());
          final RaftPeerId target = (RaftPeerId) args[0];
          transfersSent.add(target);
          return RaftClientReply.newBuilder().setClientId(clientId).setServerId(target).setGroupId(groupId).setCallId(1L)
              .setSuccess().build();
        });
    return (RaftClient) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { RaftClient.class },
        (proxy, method, args) -> {
          if ("admin".equals(method.getName()))
            return admin;
          throw new UnsupportedOperationException(method.getName());
        });
  }

  private static RaftPeer peer(final RaftPeerId id) {
    return RaftPeer.newBuilder().setId(id).setAddress("localhost:" + id.toString().substring(id.toString().indexOf('_') + 1))
        .build();
  }
}
