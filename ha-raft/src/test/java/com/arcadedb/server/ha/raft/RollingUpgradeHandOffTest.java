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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15625: during a rolling upgrade, shutdown leadership hand-off prefers an already-upgraded peer
 * (identified via negotiated capabilities, never version strings) over an un-upgraded peer, and falls back
 * to today's order when no upgraded peer is eligible.
 */
class RollingUpgradeHandOffTest extends BaseRaftHATest {

  private static final long   CAPABILITY_CONVERGENCE_TIMEOUT_MS = 30_000L;
  private static final String UPGRADE_TOKEN                     = "issue-15625-upgraded-build";

  private static final Set<String> OLD_BUILD = PeerCapabilities.LOCAL;
  private static final Set<String> NEW_BUILD;

  static {
    final Set<String> upgraded = new HashSet<>(PeerCapabilities.LOCAL);
    upgraded.add(UPGRADE_TOKEN);
    NEW_BUILD = Set.copyOf(upgraded);
  }

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected boolean persistentRaftStorage() {
    return true;
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void statefulSetRollingUpgradeMovesLeadershipAtMostTwiceAndNeverOntoAnUnupgradedPeerWhenAnUpgradedOneIsEligible()
      throws Exception {
    // Move leadership to the highest ordinal (node 2) so the StatefulSet rolling update restarts the leader first.
    final int highestOrdinal = getServerCount() - 1;
    final int initialLeader = requireLeaderIndex();
    if (initialLeader != highestOrdinal) {
      raftServerOf(initialLeader).transferLeadership(peerIdForIndex(highestOrdinal), 15_000L);
      assertThat(waitForLeaderIndex(highestOrdinal, 15_000L)).isTrue();
    }

    // All three nodes start on OLD_BUILD. Ensure the leader has observed both peers' capabilities.
    final Set<Integer> upgradedNodes = new HashSet<>();
    for (int i = 0; i < getServerCount(); i++)
      raftServerOf(i).setAdvertisedCapabilities(OLD_BUILD);
    for (int i = 0; i < getServerCount(); i++)
      if (i != highestOrdinal)
        awaitObserved(highestOrdinal, peerIdForIndex(i), caps -> caps != null && caps.equals(OLD_BUILD));

    int currentLeader = highestOrdinal;
    int leadershipMoves = 0;

    // StatefulSet rolling update order: highest ordinal down to 0 (2 -> 1 -> 0).
    for (int ordinal = highestOrdinal; ordinal >= 0; ordinal--) {
      final int podOrdinal = ordinal;
      final boolean wasLeader = (currentLeader == podOrdinal);
      final boolean hadEligibleUpgradedPeer = !upgradedNodes.isEmpty()
          && upgradedNodes.stream().anyMatch(idx -> idx != podOrdinal && getServer(idx).isStarted());

      if (wasLeader) {
        // Ensure the stopping leader has observed every live peer's current capabilities before shutdown hand-off.
        for (int i = 0; i < getServerCount(); i++) {
          if (i == ordinal || !getServer(i).isStarted())
            continue;
          final Set<String> expected = upgradedNodes.contains(i) ? NEW_BUILD : OLD_BUILD;
          awaitObserved(ordinal, peerIdForIndex(i), caps -> caps != null && caps.equals(expected));
        }
      }

      // Stop and restart the pod onto NEW_BUILD.
      final RaftHAServer stoppingHa = raftServerOf(ordinal);
      getServer(ordinal).stop();

      if (wasLeader) {
        assertThat(stoppingHa.getShutdownHandOff())
            .as("graceful stop of leader ordinal %d must hand off leadership", ordinal)
            .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
        final int nextLeader = waitForAnyLeaderExcept(ordinal, 15_000L);
        assertThat(nextLeader).as("a surviving peer must take leadership after ordinal %d stops", ordinal)
            .isGreaterThanOrEqualTo(0);
        if (nextLeader != currentLeader)
          leadershipMoves++;
        if (hadEligibleUpgradedPeer)
          assertThat(upgradedNodes)
              .as("leadership must move onto an already-upgraded peer (upgraded=%s), never an un-upgraded peer (got %d)",
                  upgradedNodes, nextLeader)
              .contains(nextLeader);
        currentLeader = nextLeader;
      }

      Thread.sleep(1_500L);
      startServer(ordinal);
      raftServerOf(ordinal).setAdvertisedCapabilities(NEW_BUILD);
      upgradedNodes.add(ordinal);

      assertThat(awaitReplicationIsCompleted(ordinal))
          .as("restarted ordinal %d must catch up before the next pod is upgraded", ordinal)
          .isTrue();

      // Confirm the current leader observes the restarted peer's NEW_BUILD capabilities and Raft contact.
      final int leaderAfterRestart = requireLeaderIndex();
      currentLeader = leaderAfterRestart;
      if (leaderAfterRestart != ordinal) {
        awaitObserved(leaderAfterRestart, peerIdForIndex(ordinal), caps -> caps != null && caps.contains(UPGRADE_TOKEN));
        awaitReachable(leaderAfterRestart, peerIdForIndex(ordinal));
      }
    }

    assertThat(leadershipMoves)
        .as("a 3-node StatefulSet rolling upgrade starting on the highest-ordinal leader must move leadership at most twice")
        .isLessThanOrEqualTo(2);
    assertThat(upgradedNodes).containsExactlyInAnyOrder(0, 1, 2);
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void mixedClusterHandOffDeterministicallySelectsTheUpgradedPeerOverAnUnupgradedPeer() throws Exception {
    // Pin leadership on node 0 (OLD_BUILD); node 1 is OLD_BUILD (earlier in iteration order) and node 2 is NEW_BUILD.
    final int initialLeader = requireLeaderIndex();
    if (initialLeader != 0) {
      raftServerOf(initialLeader).transferLeadership(peerIdForIndex(0), 15_000L);
      assertThat(waitForLeaderIndex(0, 15_000L)).isTrue();
    }

    raftServerOf(0).setAdvertisedCapabilities(OLD_BUILD);
    raftServerOf(1).setAdvertisedCapabilities(OLD_BUILD);
    raftServerOf(2).setAdvertisedCapabilities(NEW_BUILD);

    awaitObserved(0, peerIdForIndex(1), caps -> caps != null && caps.equals(OLD_BUILD));
    awaitObserved(0, peerIdForIndex(2), caps -> caps != null && caps.contains(UPGRADE_TOKEN));
    awaitReachable(0, peerIdForIndex(1));
    awaitReachable(0, peerIdForIndex(2));

    final RaftHAServer leaderHa = raftServerOf(0);
    leaderHa.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, true);
    getServer(0).stop();

    assertThat(leaderHa.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(waitForLeaderIndex(2, 15_000L))
        .as("hand-off must select the upgraded peer (node 2) over the un-upgraded peer (node 1) even though node 1 precedes it")
        .isTrue();
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void fallsBackToUnupgradedEligiblePeerWhenNoUpgradedPeerIsAvailable() throws Exception {
    final int leader = requireLeaderIndex();
    final int upgradedPeer = (leader + 1) % getServerCount();
    final int unupgradedPeer = (leader + 2) % getServerCount();

    raftServerOf(leader).setAdvertisedCapabilities(OLD_BUILD);
    raftServerOf(upgradedPeer).setAdvertisedCapabilities(NEW_BUILD);
    raftServerOf(unupgradedPeer).setAdvertisedCapabilities(OLD_BUILD);

    awaitObserved(leader, peerIdForIndex(upgradedPeer), caps -> caps != null && caps.contains(UPGRADE_TOKEN));
    awaitObserved(leader, peerIdForIndex(unupgradedPeer), caps -> caps != null && caps.equals(OLD_BUILD));

    // Mark the upgraded peer as lagging in the leader's ClusterMonitor so it is ineligible while the cluster keeps
    // a 3-node quorum; hand-off must fall back cleanly to the caught-up un-upgraded peer.
    final RaftHAServer leaderHa = raftServerOf(leader);
    final ClusterMonitor monitor = leaderHa.getClusterMonitor();
    final String upgradedPeerId = peerIdForIndex(upgradedPeer);
    final String unupgradedPeerId = peerIdForIndex(unupgradedPeer);
    monitor.updateLeaderCommitIndex(100_000L);
    monitor.updateReplicaMatchIndex(upgradedPeerId, 0L, 1L);
    monitor.updateReplicaMatchIndex(unupgradedPeerId, 100_000L, 1L);
    assertThat(monitor.isReplicaLagging(upgradedPeerId)).isTrue();
    assertThat(monitor.isReplicaLagging(unupgradedPeerId)).isFalse();

    leaderHa.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, true);
    getServer(leader).stop();

    assertThat(leaderHa.getShutdownHandOff())
        .as("when no upgraded peer is caught up, hand-off must fall back to the eligible un-upgraded peer")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(waitForLeaderIndex(unupgradedPeer, 15_000L))
        .as("the caught-up un-upgraded peer must hold leadership after fallback hand-off")
        .isTrue();
  }

  private RaftHAServer raftServerOf(final int serverIndex) {
    final RaftHAPlugin plugin = getRaftPlugin(serverIndex);
    assertThat(plugin).as("server %d runs the Raft HA plugin", serverIndex).isNotNull();
    assertThat(plugin.getRaftHAServer()).as("server %d has started its Raft server", serverIndex).isNotNull();
    return plugin.getRaftHAServer();
  }

  private boolean waitForLeaderIndex(final int expectedLeader, final long timeoutMs) throws InterruptedException {
    final long deadline = System.currentTimeMillis() + timeoutMs;
    while (System.currentTimeMillis() < deadline) {
      if (findLeaderIndex() == expectedLeader)
        return true;
      Thread.sleep(100L);
    }
    return findLeaderIndex() == expectedLeader;
  }

  private int waitForAnyLeaderExcept(final int excludedIndex, final long timeoutMs) throws InterruptedException {
    final long deadline = System.currentTimeMillis() + timeoutMs;
    while (System.currentTimeMillis() < deadline) {
      for (int i = 0; i < getServerCount(); i++) {
        if (i == excludedIndex || !getServer(i).isStarted())
          continue;
        final RaftHAPlugin plugin = getRaftPlugin(i);
        if (plugin != null && plugin.getRaftHAServer() != null && plugin.getRaftHAServer().isLeader())
          return i;
      }
      Thread.sleep(100L);
    }
    return -1;
  }

  private void awaitObserved(final int observerIndex, final String peerId, final Predicate<Set<String>> settled)
      throws InterruptedException {
    final RaftHAServer observer = raftServerOf(observerIndex);
    final long deadline = System.currentTimeMillis() + CAPABILITY_CONVERGENCE_TIMEOUT_MS;
    Set<String> observed = observedCapabilities(observer, peerId);
    while (!settled.test(observed) && System.currentTimeMillis() < deadline) {
      Thread.sleep(200L);
      observed = observedCapabilities(observer, peerId);
    }
    assertThat(settled.test(observed))
        .as("observer %d must observe expected capabilities for peer %s (last=%s)", observerIndex, peerId, observed)
        .isTrue();
  }

  private void awaitReachable(final int leaderIndex, final String peerId) throws InterruptedException {
    final RaftHAServer leader = raftServerOf(leaderIndex);
    final long deadline = System.currentTimeMillis() + 15_000L;
    while (!leader.handoffReachablePeers().contains(peerId) && System.currentTimeMillis() < deadline)
      Thread.sleep(100L);
    assertThat(leader.handoffReachablePeers()).contains(peerId);
  }

  private static Set<String> observedCapabilities(final RaftHAServer observer, final String peerId) {
    final PeerCapabilityRegistry.Advertisement advertisement =
        observer.getPeerCapabilityRegistry().freshAdvertisementOf(peerId);
    return advertisement != null ? advertisement.capabilities() : null;
  }
}
