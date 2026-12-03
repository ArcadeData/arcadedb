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

import com.arcadedb.GlobalConfiguration;
import org.apache.ratis.protocol.RaftPeerId;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #12240: a leader that is shut down gracefully (SIGTERM, a Kubernetes node drain) closed Raft without handing
 * its leadership to a follower, so the cluster had no leader, and took no writes, for a whole election timeout.
 * {@code RaftHAServer.stop()} now hands it off first, with the targeted transfer only, unless
 * {@code arcadedb.ha.leaderHandOffOnShutdown} is false or its budget is 0.
 * <p>
 * Every test stops a server through {@code ArcadeDBServer.stop()}, the path SIGTERM takes, and reads what the hand-off
 * of that stop did from the {@code RaftHAServer} the stop released. A {@code HANDED_OFF} outcome is reported only when
 * leadership had settled on another peer before Raft was closed, so it does not depend on how fast the followers react.
 */
class LeaderHandOffOnShutdownIT extends BaseRaftHATest {

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Test
  void stoppingTheLeaderHandsItsLeadershipToAFollowerFirst() {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    final RaftPeerId oldLeaderId = ha.getLocalPeerId();

    getServer(leader).stop();

    assertThat(ha.getShutdownHandOff())
        .as("a graceful stop of the leader must hand its leadership to a follower before closing Raft")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);

    // Hang detector, not a latency bound: the hand-off above already proved the new leader settled.
    Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
      for (int i = 0; i < getServerCount(); i++) {
        if (i == leader)
          continue;
        final RaftPeerId seen = getRaftPlugin(i).getRaftHAServer().getLeaderId();
        assertThat(seen).as("server %d must name a leader other than the stopped one", i).isNotNull()
            .isNotEqualTo(oldLeaderId);
      }
    });

    // Only the leadership moved (#5275): the stopped leader is still a member of the Raft configuration.
    for (int i = 0; i < getServerCount(); i++) {
      if (i == leader)
        continue;
      assertThat(getRaftPlugin(i).getRaftHAServer().getLivePeers())
          .as("server %d must still list every peer, the stopped leader included", i)
          .hasSize(getServerCount())
          .anyMatch(peer -> peer.getId().equals(oldLeaderId));
    }
  }

  @Test
  void stoppingTheLeaderWithNoReachableFollowerCarriesOnWithTheShutdown() {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    // A short budget: the followers are gone, so every candidate spends its slice and the hand-off gives up.
    ha.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN_TIMEOUT_MS, 2_000L);
    for (int i = 0; i < getServerCount(); i++)
      if (i != leader)
        getServer(i).stop();

    getServer(leader).stop();

    assertThat(ha.getShutdownHandOff())
        .as("with no follower to take the leadership the hand-off must give up and let the shutdown go on")
        .isEqualTo(RaftHAServer.ShutdownHandOff.NOT_HANDED_OFF);
    assertThat(getServer(leader).isStarted()).as("the leader must still complete its shutdown").isFalse();
  }

  @Test
  void disconnectingTheLeaderFromTheClusterHandsItsLeadershipOffToo() {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();

    // The 'disconnect cluster' server command: it closes Raft through the same RaftHAServer.stop() as a shutdown.
    getRaftPlugin(leader).disconnectCluster();

    assertThat(ha.getShutdownHandOff())
        .as("disconnecting the leader from the cluster must hand its leadership to a follower first")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
  }

  @Test
  void theSwitchTurnsTheHandOffOff() {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    ha.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, false);

    getServer(leader).stop();

    assertThat(ha.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.DISABLED);
  }

  @Test
  void aBudgetOfZeroTurnsTheHandOffOffAndLeavesTheLeaderInPlace() {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    ha.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN_TIMEOUT_MS, 0L);

    assertThat(ha.handOffLeadershipOnShutdown()).isEqualTo(RaftHAServer.ShutdownHandOff.DISABLED);
    assertThat(ha.isLeader()).as("a disabled hand-off must not move the leadership").isTrue();
  }

  @Test
  void stoppingAFollowerLeavesTheLeaderInPlace() {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    final RaftHAServer followerHa = getRaftPlugin(follower).getRaftHAServer();

    getServer(follower).stop();

    assertThat(followerHa.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.NOT_LEADER);
    assertThat(getRaftPlugin(leader).getRaftHAServer().isLeader())
        .as("stopping a follower must not move the leadership").isTrue();
  }
}
