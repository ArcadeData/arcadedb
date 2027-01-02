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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The wait of the leader's run that creates again the indexes a truncate dropped (issue #14339): each wait for readiness lasts the
 * quorum timeout and never less than a floor, so a quorum timeout of zero or less does not make the loop that waits again spin.
 */
class PendingIndexRebuildRecoveryTest {

  @Test
  void aQuorumTimeoutOfZeroOrLessWaitsTheFloor() {
    assertThat(PendingIndexRebuildRecovery.readyWaitMillis(0L)).isEqualTo(PendingIndexRebuildRecovery.MIN_READY_WAIT_MS);
    assertThat(PendingIndexRebuildRecovery.readyWaitMillis(-1L)).isEqualTo(PendingIndexRebuildRecovery.MIN_READY_WAIT_MS);
    assertThat(PendingIndexRebuildRecovery.readyWaitMillis(Long.MIN_VALUE)).isEqualTo(PendingIndexRebuildRecovery.MIN_READY_WAIT_MS);
  }

  @Test
  void aPositiveQuorumTimeoutIsWaitedAsItIs() {
    assertThat(PendingIndexRebuildRecovery.readyWaitMillis(30_000L)).isEqualTo(30_000L);
    assertThat(PendingIndexRebuildRecovery.readyWaitMillis(PendingIndexRebuildRecovery.MIN_READY_WAIT_MS + 1))
        .isEqualTo(PendingIndexRebuildRecovery.MIN_READY_WAIT_MS + 1);
  }

  /** Issue #15797: a leader that is not ready yet stops waiting once its shutdown is requested, although it still leads. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void aLeaderAskedToShutDownStopsWaitingToBeReady() throws Exception {
    final FakeRaftHAServer raft = leaderInTerm(3L);
    final PendingIndexRebuildRecovery recovery = recoveryOf(raft);
    final AtomicInteger waits = new AtomicInteger();
    recovery.readinessWait = r -> {
      if (waits.incrementAndGet() == 2)
        raft.shutdownRequested(true);
      return false;
    };
    try {
      recovery.recoverAsNewLeader(raft);

      assertThat(recovery.awaitQueuedRuns(30, TimeUnit.SECONDS)).as("the run ended").isTrue();
      assertThat(waits.get()).as("no wait after the shutdown was requested").isEqualTo(2);
      assertThat(recovery.getLeaderRunEndedTerm()).isEqualTo(3L);
    } finally {
      recovery.shutdown();
    }
  }

  /** Issue #15797: the leader change that reaches a node already shutting down starts nothing, not even the wait. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aNodeShuttingDownThatIsElectedDoesNotWaitToBeReady() throws Exception {
    final FakeRaftHAServer raft = leaderInTerm(3L).shutdownRequested(true);
    final PendingIndexRebuildRecovery recovery = recoveryOf(raft);
    final AtomicInteger waits = new AtomicInteger();
    recovery.readinessWait = r -> {
      waits.incrementAndGet();
      return true;
    };
    try {
      recovery.recoverAsNewLeader(raft);

      assertThat(recovery.awaitQueuedRuns(30, TimeUnit.SECONDS)).as("the run ended").isTrue();
      assertThat(waits.get()).isZero();
    } finally {
      recovery.shutdown();
    }
  }

  @Test
  void theHandOffDoesNotWaitWhenNoIndexIsBeingCreated() {
    final PendingIndexRebuildRecovery recovery = recoveryOf(leaderInTerm(3L));
    assertThat(recovery.awaitRunningBuild(0L)).isTrue();
    recovery.shutdown();
  }

  private static FakeRaftHAServer leaderInTerm(final long term) {
    return FakeRaftHAServer.detached().leader(true).currentTerm(term).shutdownRequested(false);
  }

  private static PendingIndexRebuildRecovery recoveryOf(final FakeRaftHAServer raft) {
    final ArcadeStateMachine sm = new ArcadeStateMachine();
    sm.setRaftHAServer(raft);
    return sm.indexRecovery;
  }
}
