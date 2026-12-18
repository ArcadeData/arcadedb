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
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.plugin.PluginManager;
import com.arcadedb.utility.StallAwareStopwatch;
import org.apache.ratis.protocol.RaftPeerId;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Field;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15239: the leadership hand-off of a leader that goes away gracefully (#12240) must be pinned by a merge-gating
 * test, on every path that reaches it. {@code Issue15238LeaderHandOffBeforePluginStopTest} pins the early call of
 * {@code ArcadeDBServer.stopInternal()}; this class pins the call at the top of {@code RaftHAServer.stop()}, which carries
 * two behaviours of its own: the hand-off of the 'disconnect cluster' command, and the second hand-off of a node that
 * became the leader again while its plugins stopped. It also measures what the hand-off is for: how long a client's
 * writes are refused while the leadership moves, against a cluster that loses its leader without one.
 * <p>
 * Every case is a control of the others: with the hand-off switched off ({@code arcadedb.ha.leaderHandOffOnShutdown}),
 * the same measurement must show the election timeout the hand-off exists to avoid, so the bound below can fail.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class LeaderHandOffOnShutdownTest extends BaseRaftHATest {

  private static final String STAND_IN_NAME = "Issue15239LeadershipReclaimingPlugin";
  private static final String TYPE_NAME     = "HandOffWrite";

  /**
   * The tripwire between a hand-off and a full election: half of {@code arcadedb.ha.electionTimeoutMin} (5 s by default),
   * the least time a cluster that lost its leader without a hand-off takes to elect a new one.
   */
  private static final long HAND_OFF_GAP_BOUND_MS = GlobalConfiguration.HA_ELECTION_TIMEOUT_MIN.getValueAsLong() / 2;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void stoppingTheLeaderUnderAWriteLoadRefusesWritesOnlyForTheHandOff() throws Exception {
    final WriteGap gap = stopTheLeaderUnderAWriteLoad(true);

    assertThat(gap.handOff).as("a graceful stop of the leader must hand its leadership to a follower before closing Raft")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(gap.newLeaderWhenStopReturned)
        .as("a hand-off leaves a new leader in place by the time the stop returns, not one election timeout later").isTrue();
    assertThat(gap.longestWindowMs)
        .as("the longest window without an acknowledged write (%s)", gap)
        .isLessThan(HAND_OFF_GAP_BOUND_MS);
  }

  /** The negative control of the case above: the same measurement can fail, and does so without the hand-off. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void withoutTheHandOffTheSameWriteLoadWaitsForAnElection() throws Exception {
    final WriteGap gap = stopTheLeaderUnderAWriteLoad(false);

    assertThat(gap.handOff).isEqualTo(RaftHAServer.ShutdownHandOff.DISABLED);
    assertThat(gap.longestWindowMs)
        .as("without a hand-off the writes wait for an election (%s)", gap)
        .isGreaterThanOrEqualTo(HAND_OFF_GAP_BOUND_MS);
  }

  /** Moved over from {@code LeaderHandOffOnShutdownIT}, which runs only in the nightly lane. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void disconnectingTheLeaderFromTheClusterHandsItsLeadershipOffToo() {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    final RaftPeerId oldLeaderId = ha.getLocalPeerId();

    // The 'disconnect cluster' server command: it closes Raft through RaftHAServer.stop(), with no server shutdown around
    // it, so the early hand-off of ArcadeDBServer.stopInternal() never runs.
    getRaftPlugin(leader).disconnectCluster();

    assertThat(ha.getShutdownHandOff())
        .as("disconnecting the leader from the cluster must hand its leadership to a follower first")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(survivorLeads(leader, oldLeaderId)).as("a follower must lead once the disconnect returns").isTrue();
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void theSwitchTurnsTheHandOffOfADisconnectOff() {
    final int leader = requireLeaderIndex();
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    ha.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, false);

    getRaftPlugin(leader).disconnectCluster();

    assertThat(ha.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.DISABLED);
    assertThat(survivorLeads(leader, ha.getLocalPeerId()))
        .as("without a hand-off no follower leads right after the disconnect: they wait for an election timeout").isFalse();
  }

  /**
   * The early hand-off of {@code ArcadeDBServer.stopInternal()} runs before any plugin stops, and the Raft server stays
   * up until {@code RaftHAServer.stop()} closes it, so the node can be the leader again by then. A plugin stopped ahead
   * of the Raft plugin moves the leadership back to the stopping node from inside its {@code stopService()}: only the
   * call in {@code RaftHAServer.stop()} can hand it off a second time.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aLeaderThatTakesTheLeadershipBackWhileItsPluginsStopHandsItOffAgainInTheRaftStop() throws Exception {
    final int leader = requireLeaderIndex();
    final ArcadeDBServer leaderServer = getServer(leader);
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    final RaftPeerId stoppingId = ha.getLocalPeerId();

    final LeadershipReclaimingPlugin standIn = new LeadershipReclaimingPlugin(this, leader, ha);
    registerStartedPluginLast(leaderServer, standIn);

    leaderServer.stop();
    final boolean survivorLeads = survivorLeads(leader, stoppingId);

    assertThat(standIn.failure.get()).as("the stand-in plugin must have moved the leadership back").isNull();
    assertThat(standIn.handOffSeenAtStop.get()).as("the early hand-off ran before the plugin stopped")
        .isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(standIn.leaderAgainAtStop.get()).as("the stopping node must have been the leader again").isTrue();
    assertThat(ha.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(survivorLeads)
        .as("the node led again when Raft was closed: RaftHAServer.stop() must hand the leadership off a second time, "
            + "or the survivors have no leader for an election timeout")
        .isTrue();
  }

  /** True when a server other than {@code stopped} names itself the leader right now, without waiting for anything. */
  private boolean survivorLeads(final int stopped, final RaftPeerId stoppedId) {
    for (int i = 0; i < getServerCount(); i++) {
      if (i == stopped)
        continue;
      final RaftHAPlugin plugin = getRaftPlugin(i);
      final RaftHAServer survivor = plugin != null ? plugin.getRaftHAServer() : null;
      if (survivor != null && survivor.isLeader() && !stoppedId.equals(survivor.getLocalPeerId()))
        return true;
    }
    return false;
  }

  /**
   * Stops the leader while a client writes through a follower, one write at a time, and reports the longest window
   * between two acknowledged writes, discounted of the JVM stalls inside it.
   */
  private WriteGap stopTheLeaderUnderAWriteLoad(final boolean handOff) throws Exception {
    final int leader = requireLeaderIndex();
    final int survivor = firstFollowerOf(leader);
    final RaftHAServer ha = getRaftPlugin(leader).getRaftHAServer();
    final RaftPeerId oldLeaderId = ha.getLocalPeerId();
    ha.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, handOff);

    getServerDatabase(leader, getDatabaseName()).command("sql", "CREATE DOCUMENT TYPE " + TYPE_NAME + " IF NOT EXISTS");
    for (int i = 0; i < getServerCount(); i++)
      waitForReplicationIsCompleted(i);
    assertThat(insert(survivor, "warm-up")).as("a write through the follower before the stop").isEqualTo(200);

    final SteadyWriter writer = new SteadyWriter(survivor, handOff ? HAND_OFF_GAP_BOUND_MS : 0L);
    final Thread thread = new Thread(writer, "issue-15239-steady-writer");
    thread.start();
    try {
      Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> writer.acknowledged.get() >= 10);

      getServer(leader).stop();
      final boolean newLeaderWhenStopReturned = survivorLeads(leader, oldLeaderId);

      // The window closes with a write the new leader took after the old one had gone: wait for a few of them
      final long acknowledgedAtStop = writer.acknowledged.get();
      Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(50))
          .until(() -> writer.failure.get() != null || writer.acknowledged.get() >= acknowledgedAtStop + 5);

      writer.running.set(false);
      thread.join(60_000);
      if (writer.failure.get() != null)
        throw new AssertionError("the steady writer failed", writer.failure.get());

      final WriteGap gap = new WriteGap(ha.getShutdownHandOff(), newLeaderWhenStopReturned, writer.longestWindowMs.get(),
          writer.longestWindowStallMs.get(), writer.acknowledged.get(), Map.copyOf(writer.refused));
      testLog("Leader stop with leaderHandOffOnShutdown=%s: %s", handOff, gap);
      return gap;
    } finally {
      writer.running.set(false);
      thread.join(60_000);
    }
  }

  /** What a stop of the leader did to a client that kept writing through a follower. */
  private record WriteGap(RaftHAServer.ShutdownHandOff handOff, boolean newLeaderWhenStopReturned, long longestWindowMs,
                          long longestWindowStallMs, long acknowledged, Map<String, Long> refused) {
    @Override
    public String toString() {
      return "hand-off " + handOff + ", new leader when the stop returned " + newLeaderWhenStopReturned
          + ", longest window without an acknowledged write " + longestWindowMs + " ms (" + longestWindowStallMs
          + " ms of JVM stall discounted), " + acknowledged + " writes acknowledged, refused " + refused;
    }
  }

  /**
   * One write at a time through the same server, for as long as {@link #running} holds. Each window between two
   * acknowledged writes is timed with a {@link StallAwareStopwatch}; with a bound, every window is held to it the moment
   * it closes.
   */
  private final class SteadyWriter implements Runnable {
    private final int                         serverIndex;
    private final long                        boundMs;
    final         AtomicBoolean               running              = new AtomicBoolean(true);
    final         AtomicLong                  acknowledged         = new AtomicLong();
    final         AtomicLong                  longestWindowMs      = new AtomicLong();
    final         AtomicLong                  longestWindowStallMs = new AtomicLong();
    final         Map<String, Long>           refused              = new ConcurrentHashMap<>();
    final         AtomicReference<Throwable>  failure              = new AtomicReference<>();

    private SteadyWriter(final int serverIndex, final long boundMs) {
      this.serverIndex = serverIndex;
      this.boundMs = boundMs;
    }

    @Override
    public void run() {
      StallAwareStopwatch sinceLastWrite = StallAwareStopwatch.start();
      try {
        for (long n = 0; running.get(); n++) {
          final int code;
          try {
            code = insert(serverIndex, "w" + n);
          } catch (final Exception e) {
            refused.merge(e.getClass().getSimpleName(), 1L, Long::sum);
            Thread.sleep(10);
            continue;
          }
          if (code != 200) {
            refused.merge("HTTP " + code, 1L, Long::sum);
            Thread.sleep(10);
            continue;
          }
          final long windowMs = sinceLastWrite.effectiveMs();
          if (windowMs > longestWindowMs.get()) {
            longestWindowMs.set(windowMs);
            longestWindowStallMs.set(sinceLastWrite.stallMs());
          }
          if (boundMs > 0)
            sinceLastWrite.assertGaveUpWithin(boundMs, "hand-off, not a full election");
          acknowledged.incrementAndGet();
          sinceLastWrite = StallAwareStopwatch.start();
        }
      } catch (final Throwable t) {
        failure.set(t);
      }
    }
  }

  private int insert(final int serverIndex, final String key) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        getServerHttpUrl(serverIndex, "/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setConnectTimeout(5_000);
    connection.setReadTimeout(30_000);
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    try {
      formatPayload(connection,
          new JSONObject().put("language", "sql").put("command", "INSERT INTO " + TYPE_NAME + " SET k = '" + key + "'"));
      final int code = connection.getResponseCode();
      // Drain the answer so the connection can be reused
      if (code >= 400) {
        if (connection.getErrorStream() != null)
          connection.getErrorStream().readAllBytes();
      } else
        connection.getInputStream().readAllBytes();
      return code;
    } finally {
      connection.disconnect();
    }
  }

  /**
   * Registers {@code plugin} as the LAST plugin of the server's registry, and marks it started, so
   * {@code PluginManager.stopPlugins()} stops it FIRST, after the early hand-off and before the Raft plugin.
   */
  private static void registerStartedPluginLast(final ArcadeDBServer server, final ServerPlugin plugin) throws Exception {
    final Field field = ArcadeDBServer.class.getDeclaredField("pluginManager");
    field.setAccessible(true);
    final PluginManager pluginManager = (PluginManager) field.get(server);
    pluginManager.registerPlugin(STAND_IN_NAME, plugin);
    pluginManager.getPluginDescriptor(STAND_IN_NAME).setStarted(true);
  }

  /** Moves the leadership back to its own server, from the leader the early hand-off chose, when it is stopped. */
  private static final class LeadershipReclaimingPlugin implements ServerPlugin {
    private final LeaderHandOffOnShutdownTest                   test;
    private final int                                           serverIndex;
    private final RaftHAServer                                  ha;
    final         AtomicBoolean                                 leaderAgainAtStop = new AtomicBoolean();
    final         AtomicReference<RaftHAServer.ShutdownHandOff> handOffSeenAtStop = new AtomicReference<>();
    final         AtomicReference<Throwable>                    failure           = new AtomicReference<>();

    private LeadershipReclaimingPlugin(final LeaderHandOffOnShutdownTest test, final int serverIndex,
        final RaftHAServer ha) {
      this.test = test;
      this.serverIndex = serverIndex;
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
      try {
        handOffSeenAtStop.set(ha.getShutdownHandOff());

        // The leader the early hand-off chose gives the leadership back to the stopping node
        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100))
            .until(() -> currentLeaderIndex() >= 0);
        test.getRaftPlugin(currentLeaderIndex()).getRaftHAServer()
            .transferLeadership(test.peerIdForIndex(serverIndex), 10_000);
        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100)).until(ha::isLeader);
        leaderAgainAtStop.set(true);
      } catch (final Throwable t) {
        failure.set(t);
      }
    }

    private int currentLeaderIndex() {
      for (int i = 0; i < test.getServerCount(); i++) {
        if (i == serverIndex)
          continue;
        final RaftHAPlugin plugin = test.getRaftPlugin(i);
        final RaftHAServer other = plugin != null ? plugin.getRaftHAServer() : null;
        if (other != null && other.isLeader())
          return i;
      }
      return -1;
    }
  }
}
