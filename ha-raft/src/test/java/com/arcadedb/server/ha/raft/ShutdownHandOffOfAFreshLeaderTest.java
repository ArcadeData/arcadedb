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
import com.arcadedb.server.CallLog;
import com.arcadedb.utility.StallAwareStopwatch;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15802: a leader elected moments before its shutdown has no eligible follower yet, because none has acknowledged an
 * append of its term, and the shutdown hand-off gave up at once, leaving the cluster without a leader for an election
 * timeout. It now waits, for a short grace, for the first answer of a follower. The reachability rule itself is the real
 * one, fed with the follower states Ratis reports: match index -1 and an old last contact on a new leader.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
@Timeout(value = 2, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
class ShutdownHandOffOfAFreshLeaderTest {
  private static final RaftPeerId SELF      = RaftPeerId.valueOf("peer-a_2434");
  private static final RaftPeerId B         = RaftPeerId.valueOf("peer-b_2435");
  private static final RaftPeerId C         = RaftPeerId.valueOf("peer-c_2436");
  /** Far above the grace, so spending it cannot be mistaken for spending the grace. */
  private static final long       BUDGET_MS = 60_000L;

  private static final List<RaftPeer>            PEERS         = List.of(peer(SELF), peer(B), peer(C));
  private static final List<Map<String, Object>> NONE_ANSWERED = List.of(follower(B, -1L, 10_001L), follower(C, -1L, 10_001L));
  private static final List<Map<String, Object>> B_ANSWERED    = List.of(follower(B, 42L, 5L), follower(C, -1L, 10_001L));
  private static final List<Map<String, Object>> GONE_SILENT   = List.of(follower(B, 42L, 30_000L), follower(C, 42L, 30_000L));

  private FakeRaftHAServer raft;

  @BeforeEach
  void setUp() {
    raft = FakeRaftHAServer.detached();
    ((RaftHAServer) raft).configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN_TIMEOUT_MS, BUDGET_MS);
    // Only its presence is read: the transfer itself is answered by the fake
    raft.returns("getClient", Proxy.newProxyInstance(RaftClient.class.getClassLoader(), new Class<?>[] { RaftClient.class },
        (proxy, method, args) -> null));
    raft.localPeerId(SELF);
    raft.leaderId(SELF);
    raft.leader(true);
    raft.returns("getLivePeers", PEERS);
    raft.returns("transferLeadership", true);
  }

  @Test
  void aFollowerThatAnswersWithinTheGraceIsHandedTheLeadership() {
    raft.followerStates(NONE_ANSWERED);
    final AtomicInteger selections = new AtomicInteger();
    raft.on("getLivePeers", args -> {
      if (selections.incrementAndGet() == 3)
        raft.followerStates(B_ANSWERED);
      return PEERS;
    });

    raft.prepareForShutdown();

    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(raft.calls("transferLeadership")).as("one targeted hand-off, with no bare step-down").hasSize(1);
    final List<Object> transfer = raft.calls("transferLeadership").getFirst();
    assertThat((Long) transfer.get(0)).as("the wait is taken out of the budget").isLessThan(BUDGET_MS).isPositive();
    assertThat(transfer.get(1)).isEqualTo(false);
  }

  @Test
  void aLeaderWhoseFollowersNeverAnswerGivesUpAtTheGraceNotAtTheBudget() {
    raft.followerStates(NONE_ANSWERED);

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    raft.prepareForShutdown();
    stopwatch.assertGaveUpWithin(BUDGET_MS / 2, "the grace for a first answer, not the whole budget");

    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.NOT_HANDED_OFF);
    assertThat(raft.calls("transferLeadership")).as("no transfer to a peer that never answered (#8556)").isEmpty();
  }

  /** The cost #13979 is about: followers that stopped before the leader answered it once, and will not come back. */
  @Test
  void aLeaderWhoseFollowersWentSilentDoesNotWait() {
    raft.followerStates(GONE_SILENT);

    raft.prepareForShutdown();

    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.NOT_HANDED_OFF);
    assertThat(raft.calls("getLivePeers")).as("the candidates are selected once").hasSize(1);
    assertThat(raft.calls("transferLeadership")).isEmpty();
  }

  /** The early hand-off found nobody and tried nobody: the one of {@code stop()} is not a second round of the same wait. */
  @Test
  void aHandOffThatFoundNoFollowerIsTriedAgainByTheStop() {
    raft.followerStates(GONE_SILENT);
    raft.prepareForShutdown();
    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.NOT_HANDED_OFF);

    raft.followerStates(B_ANSWERED);
    raft.prepareForShutdown();

    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
  }

  @Test
  void aHandOffWhoseTransfersFailedIsNotTriedAgain() {
    raft.followerStates(B_ANSWERED);
    raft.returns("transferLeadership", false);

    raft.prepareForShutdown();
    raft.prepareForShutdown();

    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.NOT_HANDED_OFF);
    assertThat(raft.calls("transferLeadership")).hasSize(1);
  }

  @Test
  void leadershipThatMovesDuringTheWaitCountsAsHandedOff() {
    raft.followerStates(NONE_ANSWERED);
    // The entry guard and the first round see a leader, then another peer has won
    raft.on("isLeader", CallLog.inOrder(true, true, false));
    raft.leaderId(B);

    raft.prepareForShutdown();

    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(raft.calls("transferLeadership")).isEmpty();
  }

  @Test
  void aLeaderThatHasNotPublishedItsFollowersIsStillWaitingForThem() {
    assertThat(StepDownTargets.isAnyFollowerYetToAnswer(List.of())).isTrue();
    assertThat(StepDownTargets.isAnyFollowerYetToAnswer(List.of(Map.of("peerId", B.toString())))).isTrue();
    assertThat(StepDownTargets.isAnyFollowerYetToAnswer(B_ANSWERED)).isTrue();
    assertThat(StepDownTargets.isAnyFollowerYetToAnswer(GONE_SILENT)).isFalse();
  }

  private static RaftPeer peer(final RaftPeerId id) {
    return RaftPeer.newBuilder().setId(id).setAddress(id.toString().replace('_', ':')).build();
  }

  private static Map<String, Object> follower(final RaftPeerId id, final long matchIndex, final long lastRpcElapsedMs) {
    return Map.of("peerId", id.toString(), "matchIndex", matchIndex, "nextIndex", matchIndex + 1, "lastRpcElapsedMs",
        lastRpcElapsedMs);
  }
}
