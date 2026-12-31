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
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.plugin.PluginManager;
import org.apache.ratis.protocol.RaftPeerId;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15238: the leadership hand-off of issue #12240 sat at the top of {@code RaftHAServer.stop()}, which runs inside
 * {@code RaftHAPlugin.stopService()}, and {@code PluginManager.stopPlugins()} stops the plugins in the REVERSE of their
 * registration (discovery) order. Every plugin registered after the Raft plugin was therefore stopped while the leader
 * still held the leadership, and one of them, the auto-backup scheduler, waits up to 30 s for a running backup in its
 * {@code stopService()}: on Kubernetes the pod is SIGKILLed before the hand-off is reached and the followers wait a whole
 * election timeout, the outage #12240 closed.
 * <p>
 * The hand-off now runs first in {@code ArcadeDBServer.stopInternal()}, before any plugin is stopped. The test stands in
 * for the scheduler with a plugin registered after the Raft plugin (so it is stopped ahead of it, the position the
 * scheduler holds) and reads the cluster from inside that plugin's {@code stopService()}.
 * <p>
 * A {@code *Test}, not an IT, so it runs in the merge-gating unit-tests lane of the module: it also fails when the
 * hand-off is dropped from the stop path altogether.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15238LeaderHandOffBeforePluginStopTest extends BaseRaftHATest {

  private static final String STAND_IN_NAME = "Issue15238SlowStopPlugin";

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void theLeaderHandsItsLeadershipOffBeforeAPluginStoppedAheadOfTheRaftPluginIsStopped() throws Exception {
    final int leader = requireLeaderIndex();
    final ArcadeDBServer leaderServer = getServer(leader);
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    final RaftPeerId oldLeaderId = ha.getLocalPeerId();

    final ObservingPlugin standIn = new ObservingPlugin(ha);
    registerStartedPluginLast(leaderServer, standIn);

    leaderServer.stop();

    assertThat(standIn.stopped.get()).as("the stand-in plugin must have been stopped by the server stop").isTrue();
    assertThat(standIn.handOffSeenAtStop.get())
        .as("the leadership must already be handed off when the first plugin is stopped: a plugin that waits in its "
            + "stopService() (the backup scheduler waits up to 30 s) must not delay it")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(standIn.stillLeaderAtStop.get()).as("the stopping node must not hold the leadership at that point").isFalse();

    // The outcome of the hand-off survives the later RaftHAServer.stop(), which must not run a second one that
    // finds this node a follower and records NOT_LEADER over it.
    assertThat(ha.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);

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
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void theSwitchStillTurnsTheHandOffOffWhenTheServerStops() throws Exception {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    ha.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, false);

    final ObservingPlugin standIn = new ObservingPlugin(ha);
    registerStartedPluginLast(getServer(leader), standIn);

    getServer(leader).stop();

    assertThat(standIn.handOffSeenAtStop.get()).isEqualTo(RaftHAServer.ShutdownHandOff.DISABLED);
    assertThat(ha.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.DISABLED);
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void stoppingAFollowerHandsNothingOff() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    final RaftHAServer followerHa = getRaftPlugin(follower).getRaftHAServer();

    final ObservingPlugin standIn = new ObservingPlugin(followerHa);
    registerStartedPluginLast(getServer(follower), standIn);

    getServer(follower).stop();

    assertThat(standIn.handOffSeenAtStop.get()).isEqualTo(RaftHAServer.ShutdownHandOff.NOT_LEADER);
    assertThat(followerHa.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.NOT_LEADER);
    assertThat(getRaftPlugin(leader).getRaftHAServer().isLeader()).as("stopping a follower must not move the leadership")
        .isTrue();
  }

  /**
   * The Raft server stays up until {@code RaftHAServer.stop()} closes it, so a node that was not the leader when the
   * early hand-off ran can win an election while the plugins stop. The stop-time hand-off must still run for it: the
   * early one does not stand for the whole shutdown (review of the pull request for #15238).
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aNodeThatBecomesLeaderAfterTheEarlyHandOffHandsItsLeadershipOffWhenItIsStopped() {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    final RaftHAServer followerHa = getRaftPlugin(follower).getRaftHAServer();

    followerHa.prepareForShutdown();
    assertThat(followerHa.getShutdownHandOff()).as("a follower has nothing to hand off")
        .isEqualTo(RaftHAServer.ShutdownHandOff.NOT_LEADER);

    // The leader is told to step aside for the follower, which becomes the leader after its early step ran.
    getRaftPlugin(leader).getRaftHAServer().transferLeadership(peerIdForIndex(follower), 10_000);
    Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100))
        .untilAsserted(() -> assertThat(followerHa.isLeader()).as("the follower must have taken the leadership").isTrue());

    getServer(follower).stop();

    assertThat(followerHa.getShutdownHandOff())
        .as("the node was the leader when it was stopped: it must hand the leadership off, not skip it because an "
            + "earlier step found it a follower")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
  }

  /**
   * Registers {@code plugin} as the LAST plugin of the server's registry, and marks it started, so
   * {@code PluginManager.stopPlugins()} stops it FIRST: the position an auto-discovered plugin that sorts after the Raft
   * plugin holds.
   */
  private static void registerStartedPluginLast(final ArcadeDBServer server, final ServerPlugin plugin) throws Exception {
    final Field field = ArcadeDBServer.class.getDeclaredField("pluginManager");
    field.setAccessible(true);
    final PluginManager pluginManager = (PluginManager) field.get(server);
    pluginManager.registerPlugin(STAND_IN_NAME, plugin);
    pluginManager.getPluginDescriptor(STAND_IN_NAME).setStarted(true);
  }

  /** Records what the Raft layer of its own server reports at the moment the server stops it. */
  private static final class ObservingPlugin implements ServerPlugin {
    private final RaftHAServer                                ha;
    final         AtomicBoolean                               stopped           = new AtomicBoolean();
    final         AtomicBoolean                               stillLeaderAtStop = new AtomicBoolean(true);
    final         AtomicReference<RaftHAServer.ShutdownHandOff> handOffSeenAtStop = new AtomicReference<>();

    private ObservingPlugin(final RaftHAServer ha) {
      this.ha = ha;
    }

    @Override
    public String getName() {
      return STAND_IN_NAME;
    }

    @Override
    public void startService() {
      // NOTHING TO START: THE TEST MARKS THE PLUGIN AS STARTED
    }

    @Override
    public void stopService() {
      stillLeaderAtStop.set(ha.isLeader());
      handOffSeenAtStop.set(ha.getShutdownHandOff());
      stopped.set(true);
    }
  }
}
