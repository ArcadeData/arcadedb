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

import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link StepDownTargets#selectStepDownTargets} (issue #4808). The old {@code stepDown}
 * picked the first non-self peer in iteration order, ignoring Raft priority, follower lag, and whether
 * the peer was a priority-0 witness/replica that Ratis is told never to elect. These tests pin the new
 * selection so a {@code POST /cluster/stepdown} never hands leadership to an unsuitable node.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class RaftHAServerStepDownTargetTest {

  private static RaftPeer peer(final String id, final int priority) {
    return RaftPeer.newBuilder().setId(RaftPeerId.valueOf(id)).setAddress(id + ":2434").setPriority(priority).build();
  }

  private static List<String> ids(final List<RaftPeer> peers) {
    return peers.stream().map(p -> p.getId().toString()).toList();
  }

  @Test
  void excludesSelf() {
    final List<RaftPeer> peers = List.of(peer("n0", 0), peer("n1", 0), peer("n2", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null);
    assertThat(ids(targets)).containsExactly("n1", "n2");
  }

  @Test
  void homogeneousDefaultPrioritiesKeepEveryFollowerEligible() {
    // The common deployment: no explicit priorities, so every peer is priority-0 and equally electable.
    final List<RaftPeer> peers = List.of(peer("n0", 0), peer("n1", 0), peer("n2", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null);
    assertThat(ids(targets)).containsExactlyInAnyOrder("n1", "n2");
  }

  @Test
  void prefersHighestPriorityPeer() {
    final List<RaftPeer> peers = List.of(peer("n0", 5), peer("n1", 1), peer("n2", 9), peer("n3", 3));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null);
    // Ordered by descending priority: n2(9) > n3(3) > n1(1).
    assertThat(ids(targets)).containsExactly("n2", "n3", "n1");
  }

  @Test
  void skipsPriorityZeroWitnessWhenVotersExist() {
    // n2 is a priority-0 witness/replica; with positive-priority voters present it must never be a target.
    final List<RaftPeer> peers = List.of(peer("n0", 5), peer("n1", 3), peer("n2", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null);
    assertThat(ids(targets)).containsExactly("n1");
  }

  @Test
  void skipsLaggingFollower() {
    final List<RaftPeer> peers = List.of(peer("n0", 0), peer("n1", 0), peer("n2", 0));

    final ClusterMonitor monitor = new ClusterMonitor(10L);
    monitor.updateLeaderCommitIndex(1000L);
    monitor.updateReplicaMatchIndex("n1", 5L, 1L);    // lag 995 > threshold 10 -> lagging
    monitor.updateReplicaMatchIndex("n2", 1000L, 1L); // lag 0 -> healthy

    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), monitor);
    assertThat(ids(targets)).containsExactly("n2");
  }

  @Test
  void combinesPriorityAndLag() {
    // n2 has the highest priority but is lagging; n1 (healthy, lower priority) must win.
    final List<RaftPeer> peers = List.of(peer("n0", 1), peer("n1", 3), peer("n2", 9));

    final ClusterMonitor monitor = new ClusterMonitor(10L);
    monitor.updateLeaderCommitIndex(1000L);
    monitor.updateReplicaMatchIndex("n1", 1000L, 1L); // healthy
    monitor.updateReplicaMatchIndex("n2", 5L, 1L);    // lagging

    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), monitor);
    assertThat(ids(targets)).containsExactly("n1");
  }

  @Test
  void noEligibleTargetReturnsEmptyList() {
    // Only peers are a priority-0 witness and a lagging voter: nothing eligible, caller must defer to Ratis.
    final List<RaftPeer> peers = List.of(peer("n0", 5), peer("n1", 3), peer("n2", 0));

    final ClusterMonitor monitor = new ClusterMonitor(10L);
    monitor.updateLeaderCommitIndex(1000L);
    monitor.updateReplicaMatchIndex("n1", 5L, 1L); // the only voter is lagging

    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), monitor);
    assertThat(targets).isEmpty();
  }

  @Test
  void singleNodeClusterReturnsEmptyList() {
    final List<RaftPeer> peers = List.of(peer("n0", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null);
    assertThat(targets).isEmpty();
  }

  @Test
  void prefersUpgradedPeerWithStrictSupersetWhenLeaderRunsOlderBuild() {
    final Set<String> oldBuild = Set.of("cap-a");
    final Set<String> newBuild = Set.of("cap-a", "cap-b");
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry();
    final long gen = registry.generation();
    // n1 is still on oldBuild (appears first in cluster order); n2 is already upgraded to newBuild.
    registry.record(gen, "n1", oldBuild, "1.0");
    registry.record(gen, "n2", newBuild, "2.0");

    final List<RaftPeer> peers = List.of(peer("n0", 0), peer("n1", 0), peer("n2", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null,
        Set.of("n1", "n2"), registry, oldBuild);
    assertThat(ids(targets)).containsExactly("n2", "n1");
  }

  @Test
  void prefersUpgradedPeerWithEqualCapabilitiesWhenLeaderRunsNewerBuild() {
    final Set<String> oldBuild = Set.of("cap-a");
    final Set<String> newBuild = Set.of("cap-a", "cap-b");
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry();
    final long gen = registry.generation();
    // Leader runs newBuild; n1 is still on oldBuild, n2 is also on newBuild.
    registry.record(gen, "n1", oldBuild, "1.0");
    registry.record(gen, "n2", newBuild, "2.0");

    final List<RaftPeer> peers = List.of(peer("n0", 0), peer("n1", 0), peer("n2", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null,
        Set.of("n1", "n2"), registry, newBuild);
    assertThat(ids(targets)).containsExactly("n2", "n1");
  }

  @Test
  void fallsBackToUnupgradedPeerWhenUpgradedPeerIsLaggingOrUnreachable() {
    final Set<String> oldBuild = Set.of("cap-a");
    final Set<String> newBuild = Set.of("cap-a", "cap-b");
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry();
    final long gen = registry.generation();
    registry.record(gen, "n1", oldBuild, "1.0");
    registry.record(gen, "n2", newBuild, "2.0");

    final ClusterMonitor monitor = new ClusterMonitor(10L);
    monitor.updateLeaderCommitIndex(1000L);
    monitor.updateReplicaMatchIndex("n1", 1000L, 1L); // caught up, old build
    monitor.updateReplicaMatchIndex("n2", 5L, 1L);    // lagging, upgraded build

    final List<RaftPeer> peers = List.of(peer("n0", 0), peer("n1", 0), peer("n2", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), monitor,
        Set.of("n1", "n2"), registry, oldBuild);
    assertThat(ids(targets)).containsExactly("n1");
  }

  @Test
  void fallsBackWhenUpgradedPeerAdvertisementIsExpired() {
    final Set<String> oldBuild = Set.of("cap-a");
    final Set<String> newBuild = Set.of("cap-a", "cap-b");
    final AtomicLong clock = new AtomicLong(1_000L);
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry(5_000L);
    registry.setClock(clock::get);
    final long gen = registry.generation();
    registry.record(gen, "n2", newBuild, "2.0");

    // Advance past n2's TTL and refresh n1 only.
    clock.addAndGet(10_000L);
    registry.record(gen, "n1", oldBuild, "1.0");

    final List<RaftPeer> peers = List.of(peer("n0", 0), peer("n1", 0), peer("n2", 0));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null,
        Set.of("n1", "n2"), registry, oldBuild);
    assertThat(ids(targets)).containsExactly("n1", "n2");
  }

  @Test
  void breaksTiesWithinSameCapabilityTierByPriorityAndIgnoresVersionStrings() {
    final Set<String> oldBuild = Set.of("cap-a");
    final Set<String> newBuild = Set.of("cap-a", "cap-b");
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry();
    final long gen = registry.generation();
    // n1 advertises a higher version string ("99.0") but lacks cap-b; n2 and n3 have cap-b and differ in Raft priority.
    registry.record(gen, "n1", oldBuild, "99.0");
    registry.record(gen, "n2", newBuild, "1.0");
    registry.record(gen, "n3", newBuild, "1.0");

    final List<RaftPeer> peers = List.of(peer("n0", 1), peer("n1", 9), peer("n2", 2), peer("n3", 5));
    final List<RaftPeer> targets = StepDownTargets.selectStepDownTargets(peers, RaftPeerId.valueOf("n0"), null,
        Set.of("n1", "n2", "n3"), registry, oldBuild);
    // Upgraded peers (n3 prio 5, n2 prio 2) precede non-upgraded n1 even though n1 has higher Raft priority & version string.
    assertThat(ids(targets)).containsExactly("n3", "n2", "n1");
  }
}
