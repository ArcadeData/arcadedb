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

import org.apache.ratis.util.LifeCycle;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class HealthMonitorTest {

  static class FakeHealthTarget implements HealthMonitor.HealthTarget {
    final    AtomicReference<LifeCycle.State> state                = new AtomicReference<>(LifeCycle.State.RUNNING);
    final    AtomicInteger                    recoveryCalls        = new AtomicInteger();
    final    AtomicInteger                    persistentLagRecover = new AtomicInteger();
    final    AtomicInteger                    divergenceRecover    = new AtomicInteger();
    final    AtomicInteger                    allowlistRefreshes   = new AtomicInteger();
    final    AtomicInteger                    outboundChannelRefreshes = new AtomicInteger();
    volatile boolean                          shutdownRequested    = false;
    volatile boolean                          lagging              = false;
    volatile boolean                          stuckDiverged        = false;
    volatile long                             appliedIndex         = -1;
    volatile String                           deadUpdater          = null;

    @Override
    public LifeCycle.State getRaftLifeCycleState() {
      return state.get();
    }

    @Override
    public String getDeadStateMachineUpdater() {
      return deadUpdater;
    }

    @Override
    public boolean isShutdownRequested() {
      return shutdownRequested;
    }

    @Override
    public void restartRatisIfNeeded() {
      recoveryCalls.incrementAndGet();
    }

    @Override
    public boolean isFollowerLaggingBeyond(final long lagThreshold) {
      return lagging;
    }

    @Override
    public void recoverFromPersistentLag() {
      persistentLagRecover.incrementAndGet();
    }

    @Override
    public boolean isFollowerStuckDiverged() {
      return stuckDiverged;
    }

    @Override
    public void recoverFromDivergence() {
      divergenceRecover.incrementAndGet();
    }

    @Override
    public long getLastAppliedIndex() {
      return appliedIndex;
    }

    @Override
    public void refreshPeerAllowlist() {
      allowlistRefreshes.incrementAndGet();
    }

    @Override
    public void refreshOutboundPeerChannels() {
      outboundChannelRefreshes.incrementAndGet();
    }
  }

  /**
   * Issue #15637: the look at this node's outbound channels is driven by the tick, on every node and whatever the state
   * of the local Ratis server, like the allowlist refresh it mirrors. Nothing else calls it, so a tick that stopped
   * doing so would leave a follower holding channels to the old address of every recreated peer.
   */
  @Test
  void tickRefreshesOutboundPeerChannelsEveryTickRegardlessOfState() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    monitor.tick();
    assertThat(fake.outboundChannelRefreshes.get()).isEqualTo(2);

    fake.state.set(LifeCycle.State.CLOSED);
    monitor.tick();
    assertThat(fake.outboundChannelRefreshes.get()).isEqualTo(3);
  }

  @Test
  void tickSkipsOutboundPeerChannelRefreshWhenShutdownRequested() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.shutdownRequested = true;
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.outboundChannelRefreshes.get()).isZero();
  }

  @Test
  void tickInvokesReportResyncProgress() {
    final AtomicInteger reportCalls = new AtomicInteger();
    final HealthMonitor.HealthTarget target = new HealthMonitor.HealthTarget() {
      @Override public LifeCycle.State getRaftLifeCycleState() {
        return LifeCycle.State.RUNNING;
      }
      @Override public boolean isShutdownRequested() { return false; }
      @Override public void restartRatisIfNeeded() { }
      @Override public void reportResyncProgress() { reportCalls.incrementAndGet(); }
    };
    final HealthMonitor monitor = new HealthMonitor(target, 1000L);
    monitor.tick();
    assertThat(reportCalls.get()).isEqualTo(1);
  }

  @Test
  void tickDoesNothingWhenStateIsRunning() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isZero();
  }

  @Test
  void tickRefreshesPeerAllowlistEveryTickRegardlessOfState() {
    // Issue #4696: the allowlist must reconcile proactively on every tick, on every node, so a peer that
    // restarted with a new pod IP is admitted without first being rejected. It must run even while the
    // local Ratis server is healthy (RUNNING) - the previous behaviour refreshed only on a rejected
    // inbound connection.
    final FakeHealthTarget fake = new FakeHealthTarget();
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    monitor.tick();
    assertThat(fake.allowlistRefreshes.get()).isEqualTo(2);

    // ...and also when the local server is CLOSED (the recovery branch returns early, but the allowlist
    // refresh happens before the lifecycle-state check).
    fake.state.set(LifeCycle.State.CLOSED);
    monitor.tick();
    assertThat(fake.allowlistRefreshes.get()).isEqualTo(3);
  }

  @Test
  void tickSkipsAllowlistRefreshWhenShutdownRequested() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.shutdownRequested = true;
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.allowlistRefreshes.get()).isZero();
  }

  @Test
  void tickTriggersRecoveryOnClosed() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.CLOSED);
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isEqualTo(1);
  }

  @Test
  void tickTriggersRecoveryOnException() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.EXCEPTION);
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isEqualTo(1);
  }

  @Test
  void tickSkipsRecoveryWhenShutdownRequested() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.CLOSED);
    fake.shutdownRequested = true;
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isZero();
  }

  @Test
  void tickSkipsRecoveryOnNewState() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.NEW);
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isZero();
  }

  @Test
  void tickSkipsRecoveryOnStartingState() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.STARTING);
    final HealthMonitor monitor = new HealthMonitor(fake, 0);
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isZero();
  }

  // --- Stale-follower recovery (issue #3893) ---

  private static HealthMonitor staleMonitor(final FakeHealthTarget fake, final AtomicLong clock, final long lagThreshold,
      final long durationMs) {
    final HealthMonitor monitor = new HealthMonitor(fake, 1000, lagThreshold, durationMs);
    monitor.setClock(clock::get);
    return monitor;
  }

  @Test
  void staleFollowerDisabledWhenThresholdZero() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.lagging = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = staleMonitor(fake, clock, 0, 1000); // threshold 0 = disabled
    for (int i = 0; i < 5; i++) {
      clock.addAndGet(10_000);
      monitor.tick();
    }
    assertThat(fake.persistentLagRecover.get()).isZero();
  }

  @Test
  void staleFollowerNotTriggeredOnFirstObservation() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.lagging = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = staleMonitor(fake, clock, 1000, 5000);
    monitor.tick(); // first observation only starts the streak
    assertThat(fake.persistentLagRecover.get()).isZero();
  }

  @Test
  void staleFollowerTriggersAfterDuration() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.lagging = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = staleMonitor(fake, clock, 1000, 5000);

    monitor.tick();                 // t=0: start streak
    clock.set(3000);
    monitor.tick();                 // t=3000: still within duration
    assertThat(fake.persistentLagRecover.get()).isZero();

    clock.set(6000);
    monitor.tick();                 // t=6000: lag persisted >= 5000ms -> recover
    assertThat(fake.persistentLagRecover.get()).isEqualTo(1);
  }

  @Test
  void staleFollowerStreakResetsWhenLagClears() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.lagging = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = staleMonitor(fake, clock, 1000, 5000);

    monitor.tick();                 // t=0: start streak
    clock.set(3000);
    fake.lagging = false;           // transient catch-up: lag gone
    monitor.tick();                 // resets streak
    fake.lagging = true;
    clock.set(7000);
    monitor.tick();                 // restarts streak (only 0ms elapsed since restart)
    assertThat(fake.persistentLagRecover.get()).isZero();

    clock.set(13_000);
    monitor.tick();                 // 6000ms since restart -> recover
    assertThat(fake.persistentLagRecover.get()).isEqualTo(1);
  }

  @Test
  void staleFollowerSkippedWhenShutdownRequested() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.lagging = true;
    fake.shutdownRequested = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = staleMonitor(fake, clock, 1000, 0);
    monitor.tick();
    clock.set(10_000);
    monitor.tick();
    assertThat(fake.persistentLagRecover.get()).isZero();
  }

  @Test
  void staleFollowerStreakResetByUnhealthyState() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.lagging = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = staleMonitor(fake, clock, 1000, 5000);

    monitor.tick();                 // t=0: start streak
    clock.set(3000);
    fake.state.set(LifeCycle.State.CLOSED);
    monitor.tick();                 // unhealthy: restart path runs, streak reset
    assertThat(fake.recoveryCalls.get()).isEqualTo(1);

    fake.state.set(LifeCycle.State.RUNNING);
    clock.set(7000);
    monitor.tick();                 // streak restarts here, not enough elapsed
    assertThat(fake.persistentLagRecover.get()).isZero();
  }

  // --- Stuck-divergence recovery (issue #4741) ---

  private static HealthMonitor stuckMonitor(final FakeHealthTarget fake, final AtomicLong clock, final long durationMs,
      final boolean enabled) {
    return stuckMonitor(fake, clock, durationMs, enabled, 0);
  }

  private static HealthMonitor stuckMonitor(final FakeHealthTarget fake, final AtomicLong clock, final long durationMs,
      final boolean enabled, final int maxReformats) {
    final HealthMonitor monitor = new HealthMonitor(fake, 1000, 0L, durationMs, enabled, maxReformats);
    monitor.setClock(clock::get);
    return monitor;
  }

  /** Drives one full reformat cycle: one tick to arm the streak, then advance past the duration and tick to act. */
  private static void runStuckCycle(final HealthMonitor monitor, final AtomicLong clock, final long durationMs) {
    monitor.tick();
    clock.addAndGet(durationMs + 1000);
    monitor.tick();
  }

  @Test
  void divergenceRecoveryDisabledByLegacyConstructor() {
    // The 4-arg constructor (used before #4741) must leave diverged-follower recovery OFF.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = new HealthMonitor(fake, 1000, 0L, 1000L);
    monitor.setClock(clock::get);
    for (int i = 0; i < 5; i++) {
      clock.addAndGet(10_000);
      monitor.tick();
    }
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void divergenceRecoveryDisabledWhenFlagFalse() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 1000, false);
    for (int i = 0; i < 5; i++) {
      clock.addAndGet(10_000);
      monitor.tick();
    }
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  // --- Debounced visibility of the stuck-divergence streak (issue #8289) ---

  @Test
  void confirmedFalseWhenNeverObserved() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true);
    monitor.tick();
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isFalse();
  }

  @Test
  void confirmedFalseOnFirstObservation() {
    // A single tick must not confirm: that is exactly the brief around-an-election window the debounce
    // exists to filter (a healthy follower can cross the raw signature for an instant there).
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true); // interval=1000 (stuckMonitor's constant)
    monitor.tick(); // t=0: starts the streak
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isFalse();
  }

  @Test
  void confirmedTrueAfterOneIntervalWellBeforeTheRecoveryDuration() {
    // The whole point of #8289: an operator must see this LONG before the (much larger) recovery
    // duration elapses, not only once the reformat itself fires.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 60_000, true); // interval=1000, recovery=60s

    monitor.tick(); // t=0: starts the streak
    clock.set(1000);
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).as("time alone does not confirm").isFalse();

    monitor.tick(); // t=1000: seen again on the next tick
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).as("second consecutive observation").isTrue();
    // ... and no reformat has happened yet: the visibility signal is not the recovery action.
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void aSingleObservationThatClearsIsNeverConfirmed() {
    // The election blip: stuck on one tick, gone before the next. A status read in between - however long after
    // the first tick - must not report it (review on PR #8294).
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 60_000, true);

    monitor.tick(); // t=0: stuck
    fake.stuckDiverged = false;
    clock.set(2500); // the next tick has not run yet
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isFalse();

    monitor.tick();
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isFalse();
  }

  @Test
  void confirmedTrackedEvenWhenAutomaticRecoveryDisabled() {
    // With arcadedb.ha.divergedFollowerRecovery=false nothing self-heals a stuck follower (per that
    // setting's own javadoc), which makes this streak the ONLY signal an operator has - so it must keep
    // being tracked and confirmed regardless of the flag.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, false);

    monitor.tick();
    clock.set(1000);
    monitor.tick();
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isTrue();

    clock.set(60_000);
    monitor.tick();
    assertThat(fake.divergenceRecover.get()).as("recovery stays disabled").isZero();
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).as("still tracked and confirmed").isTrue();
  }

  @Test
  void confirmedResetsWhenConditionClears() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true);

    monitor.tick();
    clock.set(1000);
    monitor.tick();
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isTrue();

    fake.stuckDiverged = false;
    clock.set(1100);
    monitor.tick(); // condition cleared: streak resets
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isFalse();
  }

  @Test
  void divergenceNotTriggeredOnFirstObservation() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true);
    monitor.tick(); // first observation only starts the streak
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void divergenceTriggersAfterDuration() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true);

    monitor.tick();                 // t=0: start streak
    clock.set(3000);
    monitor.tick();                 // t=3000: still within duration
    assertThat(fake.divergenceRecover.get()).isZero();

    clock.set(6000);
    monitor.tick();                 // t=6000: divergence persisted >= 5000ms -> recover
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  @Test
  void divergenceStreakResetsWhenConditionClears() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true);

    monitor.tick();                 // t=0: start streak
    clock.set(3000);
    fake.stuckDiverged = false;     // transient: divergence cleared (e.g. brief election window)
    monitor.tick();                 // resets streak
    fake.stuckDiverged = true;
    clock.set(7000);
    monitor.tick();                 // restarts streak (0ms elapsed since restart)
    assertThat(fake.divergenceRecover.get()).isZero();

    clock.set(13_000);
    monitor.tick();                 // 6000ms since restart -> recover
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  @Test
  void divergenceStreakResetByUnhealthyState() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true);

    monitor.tick();                 // t=0: start streak
    clock.set(3000);
    fake.state.set(LifeCycle.State.CLOSED);
    monitor.tick();                 // unhealthy: restart path runs, streak reset
    assertThat(fake.recoveryCalls.get()).isEqualTo(1);

    fake.state.set(LifeCycle.State.RUNNING);
    clock.set(7000);
    monitor.tick();                 // streak restarts here, not enough elapsed
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void divergenceSkippedWhenShutdownRequested() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    fake.shutdownRequested = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 0, true);
    monitor.tick();
    clock.set(10_000);
    monitor.tick();
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void divergenceReformatBudgetCapsRepeatedReformats() {
    // A node whose divergence keeps reproducing must not reformat forever: the budget caps it.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true; // stays stuck across every cycle (pathological re-divergence)
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true, 2);

    for (int i = 0; i < 6; i++)
      runStuckCycle(monitor, clock, 5000);

    assertThat(fake.divergenceRecover.get())
        .as("reformats must be capped at the configured maximum")
        .isEqualTo(2);
  }

  @Test
  void confirmedStaysTrueOnceTheReformatBudgetIsExhausted() {
    // Issue #8289: once auto-recovery has given up the node stays stuck for good, so this is when the operator
    // signal matters most. The exhausted branch used to reset the streak every other tick, hiding it.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true, 1);

    runStuckCycle(monitor, clock, 5000); // reformat #1, spends the budget and resets the streak
    clock.addAndGet(1000);
    monitor.tick();                      // the post-reformat streak starts here
    // 20 ticks span four 5s recovery durations: each boundary hits the exhausted branch, which used to clear it.
    for (int i = 0; i < 20; i++) {
      clock.addAndGet(1000);
      monitor.tick();
      clock.addAndGet(500); // read between two ticks, as an HTTP poll would
      assertThat(monitor.isFollowerStuckDivergedConfirmed()).as("read after tick " + i).isTrue();
    }
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  @Test
  void divergenceUnboundedWhenMaxReformatsZero() {
    // max=0 disables the breaker: every persisted episode reformats.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 5000, true, 0);

    for (int i = 0; i < 4; i++)
      runStuckCycle(monitor, clock, 5000);

    assertThat(fake.divergenceRecover.get()).isEqualTo(4);
  }

  // --- Own recovery duration and no-progress requirement for the stuck-at-stale-term path (issue #8375) ---

  private static HealthMonitor splitDurationMonitor(final FakeHealthTarget fake, final AtomicLong clock,
      final long lagDurationMs, final long divergedDurationMs) {
    final HealthMonitor monitor = new HealthMonitor(fake, 1000, 10L, lagDurationMs, true, 0, 0, divergedDurationMs);
    monitor.setClock(clock::get);
    return monitor;
  }

  @Test
  void divergenceUsesItsOwnDurationNotTheLagRecoveryOne() {
    // The stuck-at-stale-term reformat no longer waits for the lag-recovery window: a minute of no fault tolerance
    // on a confirmed, debounced signature is what #8375 asked to cut.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    fake.appliedIndex = 42;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = splitDurationMonitor(fake, clock, 60_000, 5000);

    monitor.tick();                 // t=0: start streak
    clock.set(6000);
    monitor.tick();                 // 6s >= the 5s diverged duration, far below the 60s lag one
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  @Test
  void lagRecoveryKeepsItsOwnDurationWhenTheDivergedOneIsShorter() {
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.lagging = true;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = splitDurationMonitor(fake, clock, 60_000, 5000);

    monitor.tick();                 // t=0: start lag streak
    clock.set(30_000);
    monitor.tick();                 // well past the diverged duration, still inside the lag one
    assertThat(fake.persistentLagRecover.get()).isZero();

    clock.set(61_000);
    monitor.tick();
    assertThat(fake.persistentLagRecover.get()).isEqualTo(1);
  }

  @Test
  void legacyConstructorKeepsOneSharedDuration() {
    // Callers that predate the split pass a single duration, which must keep governing both paths.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    fake.appliedIndex = 42;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = stuckMonitor(fake, clock, 60_000, true);

    monitor.tick();
    clock.set(30_000);
    monitor.tick();
    assertThat(fake.divergenceRecover.get()).isZero();

    clock.set(61_000);
    monitor.tick();
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  @Test
  void divergenceStreakRestartsWhileTheAppliedIndexAdvances() {
    // A follower still applying old-term entries (a slow catch-up whose applier drains every batch before the next
    // arrives) can match the raw signature on every tick. It is making progress, so it is not stuck, and a shorter
    // window must not reformat it.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    fake.appliedIndex = 100;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = splitDurationMonitor(fake, clock, 60_000, 5000);

    monitor.tick(); // t=0: start streak at index 100
    for (int i = 1; i <= 20; i++) {
      clock.set(i * 1000L);
      fake.appliedIndex = 100 + i;   // progress on every tick
      monitor.tick();
    }
    assertThat(fake.divergenceRecover.get()).as("progress keeps restarting the streak").isZero();
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).as("a progressing follower is not reported stuck").isFalse();

    // Progress stops: now the window runs from the last advance.
    clock.set(21_000);
    monitor.tick();                 // same index: confirmed, streak runs from t=20000
    assertThat(monitor.isFollowerStuckDivergedConfirmed()).isTrue();
    assertThat(fake.divergenceRecover.get()).isZero();

    clock.set(25_000);
    monitor.tick();                 // 5s since the last advance
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  @Test
  void anUnreadableAppliedIndexIsNotProgress() {
    // -1 means "state unreadable" (e.g. during an in-place Ratis restart); flipping to or from it must neither restart
    // the streak nor count as an advance.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    fake.appliedIndex = -1;
    final AtomicLong clock = new AtomicLong(0);
    final HealthMonitor monitor = splitDurationMonitor(fake, clock, 60_000, 5000);

    monitor.tick();                 // t=0: start streak, index unknown
    clock.set(2000);
    fake.appliedIndex = 7;
    monitor.tick();                 // unknown -> known: not an advance
    clock.set(4000);
    fake.appliedIndex = -1;
    monitor.tick();                 // known -> unknown: not an advance
    clock.set(6000);
    fake.appliedIndex = 7;
    monitor.tick();                 // 6s since t=0 -> recover
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  // --- Crash-loop escalation (issue #5291) ---

  private static HealthMonitor crashLoopMonitor(final FakeHealthTarget fake, final boolean divergedEnabled,
      final int crashLoopThreshold) {
    // interval 0 so tick() runs synchronously; no clock needed - crash-loop escalation counts ticks, not time.
    return new HealthMonitor(fake, 1000, 0L, 5000L, divergedEnabled, 2, crashLoopThreshold);
  }

  @Test
  void crashLoopDisabledWhenThresholdZero() {
    // Threshold 0 preserves the legacy behaviour: every CLOSED tick just restarts, forever, no escalation.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.CLOSED);
    final HealthMonitor monitor = crashLoopMonitor(fake, true, 0);
    for (int i = 0; i < 20; i++)
      monitor.tick();
    assertThat(fake.recoveryCalls.get()).isEqualTo(20);
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void crashLoopEscalatesToReformatThenGivesUp() {
    // A CLOSED restart that never sticks: after the threshold, escalate once to a reformat; if it still
    // crash-loops, stop restarting entirely (give up) instead of looping forever.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.CLOSED);
    final HealthMonitor monitor = crashLoopMonitor(fake, true, 3);

    // Ticks 1..3 restart normally (streak <= threshold).
    monitor.tick();
    monitor.tick();
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isEqualTo(3);
    assertThat(fake.divergenceRecover.get()).isZero();

    // Tick 4 crosses the threshold: escalate to a one-shot reformat (no plain restart this tick).
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isEqualTo(3);
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);

    // The reformat reset the streak; ticks 5..7 restart normally again while it fails to stick.
    monitor.tick();
    monitor.tick();
    monitor.tick();
    assertThat(fake.recoveryCalls.get()).isEqualTo(6);

    // Tick 8 crosses the threshold again with the reformat already spent: give up (SEVERE, once).
    monitor.tick();
    assertThat(fake.divergenceRecover.get()).as("reformat is one-shot per episode").isEqualTo(1);

    // All further ticks are no-ops: neither restart nor reformat - the churn is stopped.
    for (int i = 0; i < 10; i++)
      monitor.tick();
    assertThat(fake.recoveryCalls.get()).as("no more restarts after give-up").isEqualTo(6);
    assertThat(fake.divergenceRecover.get()).isEqualTo(1);
  }

  @Test
  void crashLoopEscalatedFlagTracksGiveUpAndClearsOnRecovery() {
    // issue #7622: isCrashLoopEscalated() is what RaftHAServer/ServerControlPlane.isLive() consult to fail
    // the Kubernetes liveness probe once the monitor has given up, so it must flip exactly when the give-up
    // SEVERE fires, stay true while the churn is stopped, and clear the instant a healthy tick is observed
    // (which cannot happen on its own while restarts are stopped, but must not stay stuck if it ever does -
    // e.g. an operator intervening by hand, the documented way out).
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.CLOSED);
    final HealthMonitor monitor = crashLoopMonitor(fake, true, 3);

    assertThat(monitor.isCrashLoopEscalated()).isFalse();

    monitor.tick();
    monitor.tick();
    monitor.tick();
    assertThat(monitor.isCrashLoopEscalated()).as("still restarting normally, not escalated yet").isFalse();

    monitor.tick(); // crosses threshold -> one-shot reformat, not yet given up
    assertThat(monitor.isCrashLoopEscalated()).as("reformat attempted, not a give-up").isFalse();

    monitor.tick();
    monitor.tick();
    monitor.tick();
    monitor.tick(); // crosses threshold again with the reformat already spent -> give up
    assertThat(monitor.isCrashLoopEscalated()).as("gave up after the reformat also failed to stick").isTrue();

    for (int i = 0; i < 5; i++)
      monitor.tick();
    assertThat(monitor.isCrashLoopEscalated()).as("stays escalated while the churn is stopped").isTrue();

    fake.state.set(LifeCycle.State.RUNNING);
    monitor.tick();
    assertThat(monitor.isCrashLoopEscalated()).as("a healthy tick clears it").isFalse();
  }

  @Test
  void crashLoopGivesUpDirectlyWhenDivergenceRecoveryDisabled() {
    // With divergence recovery disabled there is no reformat step: escalation goes straight to give-up.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.state.set(LifeCycle.State.CLOSED);
    final HealthMonitor monitor = crashLoopMonitor(fake, false, 3);

    for (int i = 0; i < 3; i++)
      monitor.tick(); // normal restarts
    assertThat(fake.recoveryCalls.get()).isEqualTo(3);

    monitor.tick(); // crosses threshold -> give up (no reformat available)
    for (int i = 0; i < 5; i++)
      monitor.tick();
    assertThat(fake.recoveryCalls.get()).as("stopped restarting at give-up").isEqualTo(3);
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void crashLoopStreakResetsWhenHealthyAgain() {
    // A restart that sticks (node returns to RUNNING) before the threshold must never escalate: the streak
    // resets, so a later genuinely-new incident starts counting from zero.
    final FakeHealthTarget fake = new FakeHealthTarget();
    final HealthMonitor monitor = crashLoopMonitor(fake, true, 3);

    for (int cycle = 0; cycle < 5; cycle++) {
      fake.state.set(LifeCycle.State.CLOSED);
      monitor.tick();
      monitor.tick(); // two CLOSED ticks (below threshold 3)
      fake.state.set(LifeCycle.State.RUNNING);
      monitor.tick(); // recovered -> streak resets
    }
    assertThat(fake.recoveryCalls.get()).as("every CLOSED tick restarted, none escalated").isEqualTo(10);
    assertThat(fake.divergenceRecover.get()).isZero();
  }

  @Test
  void divergenceBudgetReArmsAfterHealthyPeriod() {
    // Once the follower looks healthy for 5x the duration, the prior episode is forgotten and the
    // budget re-arms for a genuinely new divergence later.
    final FakeHealthTarget fake = new FakeHealthTarget();
    fake.stuckDiverged = true;
    final AtomicLong clock = new AtomicLong(0);
    final long duration = 5000;
    final HealthMonitor monitor = stuckMonitor(fake, clock, duration, true, 2);

    runStuckCycle(monitor, clock, duration);
    runStuckCycle(monitor, clock, duration);
    assertThat(fake.divergenceRecover.get()).as("budget consumed").isEqualTo(2);

    // Follower becomes healthy; stay healthy past the reset window (5x duration = 25000ms).
    fake.stuckDiverged = false;
    monitor.tick();                                   // start healthy streak
    clock.addAndGet(duration * 5 + 1000);
    monitor.tick();                                   // healthy long enough -> budget re-arms

    // A new divergence reformats again.
    fake.stuckDiverged = true;
    runStuckCycle(monitor, clock, duration);
    assertThat(fake.divergenceRecover.get())
        .as("budget re-armed after a sustained healthy period")
        .isEqualTo(3);
  }
}
