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
import com.arcadedb.database.Database;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.utility.FileUtils;

import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.logging.Level;

import static org.awaitility.Awaitility.await;

/**
 * Base class for Raft HA integration tests.
 * Configures servers to use the Raft HA implementation instead of the legacy HAServer.
 * Overrides lifecycle methods that depend on legacy HAServer APIs.
 */
public abstract class BaseRaftHATest extends BaseGraphServerTest {

  // 15s, down from 30s and originally from 120s, and set from a measurement rather than from a suspicion
  // (issues #6267 and #6343).
  //
  // The 120s was a reaction to two CI runs (31578870619, 31587763511) in which
  // AbandonedTicketReleaseIT stalled for the ENTIRE poll budget - once at 30s, once at 60s -
  // immediately after RaftMigrationCompactionRaceIT (a 72k-record, 24-compaction-round, 12-writer-thread IT)
  // ran in the same shared, reused JVM fork (failsafe reuseForks=true/forkCount=1 for the whole module). The
  // stalls were real, not a log-flush artifact, and never reproduced in isolation. The suspected cause was
  // ArcadeStateMachine.notifyInstallSnapshotFromLeader running its download on the JDK common ForkJoinPool,
  // shared with JDK GC/reference-handler internals - the "long-running work starves engine work" shape. That
  // caller has had its own executor since issue #6202, and #6221/#6226 added the instrument below rather than
  // guessing: a budget nothing exhausts leaves no trace of how much of it was needed.
  //
  // The measurement, over nine full ha-integration-tests runs since #6226 merged (31968696717, 31969178061,
  // 31969810563, 31972218219, 31975575222, 31977924355, 31980155942, 31980224898 and the merge run itself),
  // 235 tests each: NOT ONE wait exceeded the 10s report threshold. The corroboration is the per-class
  // elapsed time - all ten classes that call these helpers ran in every one of those runs, and the slowest
  // of them took 53s WALL CLOCK for the whole class, cluster startup and teardown included, so no single
  // wait inside it can have approached even half the old budget.
  //
  // 30s was what the rest of this class already treated as "long enough for the cluster to do anything it is
  // going to do": waitForReplicationIsCompleted, waitAllReplicasAreConnected and LEADER_ELECTION_TIMEOUT_MS
  // all use it, and matching them was the right first cut for a budget that had never been measured at all.
  //
  // The second measurement, asked for by issue #6343, is FORTY full ha-integration-tests runs on main between
  // 2026-08-18 and 2026-08-26 - every one of them after #6267's merge, 238 tests each, all 123 IT classes in
  // every run - and again NOT ONE wait reached the report threshold, now 5s rather than 10s. Sampled every
  // fifth run of the 200 the API still had logs for, so the sample spans the whole window rather than one
  // quiet stretch of it. The corroboration is sharper than last time: AbandonedTicketReleaseIT, the
  // class whose stalls bought the original 120s, now takes 13.2-17.0s WALL CLOCK for the ENTIRE class over
  // those 40 runs - cluster startup, three-node replication and teardown included - so the wait that once
  // consumed 60s of budget cannot now be consuming even a fifth of 15s.
  //
  // 15s keeps the rule the 30s cut used, applied at the resolution the instrument now has: three times the
  // largest wait the evidence can prove any run needed (< 5s). It is no longer tied to its siblings above,
  // and should not be - those three wait for an election or for a whole cluster to converge, this one waits
  // out a single snapshot-reinstall window, and the measurement says that window is a different size. A
  // genuine hang now costs 15s instead of 30s, and 105s less than it did before any of this was measured.
  //
  // Cutting further is deliberately NOT the plan: the ratchet stops here. Below ~10s the budget stops being
  // three times a measured wait and starts being the wait itself, which converts a busy runner into a red
  // lane - the trade the instrument exists to avoid. From here the instrument's job is to catch a regression
  // rather than to propose the next cut.
  //
  // Both of those measurements are indirect - they say no wait CROSSED a threshold. A later experiment for
  // issue #6343 measured the wait itself, by running the lane with the report threshold at 1ms so every wait
  // printed its duration: AbandonedTicketReleaseIT's awaitValue satisfied in 252 ms and then 1 ms
  // (run 33074663154). The budget here is sixty times the wait it exists for, which is the number that should
  // be reassuring rather than the absence of report lines.
  //
  // That experiment also found something this comment must not be read as covering: the same wait NEVER
  // completes - 120s was not enough - if the heavy ITs are moved into a failsafe fork of their own, because
  // this class turns out to pass only when RaftHAComprehensiveIT has run before it in the same JVM. That is
  // issue #6848, and it is a property of the suite and probably of the abandoned-ticket path, not of this
  // budget. Nothing here is safe to reason about under a different fork arrangement without re-measuring.
  //
  // Which means reading its lines correctly, and 2.5s is low enough that they will appear: a local run of the
  // eleven helper-calling IT classes reported a wait satisfied at 3013 ms, a perfectly ordinary one that the
  // old 5s threshold simply could not see. A line is EVIDENCE ABOUT THAT WAIT, not an alarm - what would be a
  // finding is the number in it climbing toward the budget, or a GAVE UP appearing at all. That is the whole
  // reason the elapsed and the budget are both printed: the line is only worth as much as the comparison
  // between them.
  private static final long RESYNC_RETRY_TIMEOUT_MS = 15_000;
  /**
   * Above this, a wait is worth a line in the log: it is evidence about the budget above, not noise. What
   * matters is the ratio between the two, because that is the fraction of the budget a wait can consume while
   * still saying nothing - the blindness that let the 120s stand unmeasured for years - and it is not an
   * absolute: leaving this at 5s under a 15s budget would let a wait burn a THIRD of it in silence.
   *
   * <p>The history, stated accurately because it is cited as evidence: 10s of 120s (issue #6221) was a
   * twelfth; 5s of 30s (issue #6267) was a sixth, so that cut halved the resolution even as it improved the
   * budget; 2.5s of 15s (issue #6343) is a sixth again. So the rule is not "it has always been a sixth" - it
   * has been a sixth since #6267, and this cut holds it there rather than letting it slip to a third. A sixth
   * is the floor the equality in {@code SlowWaitInstrumentTest} now pins, and the twelfth is worth knowing
   * only as the reminder that a budget can be so large that even a generous threshold sees nothing.
   *
   * @see #slowWaitReport(String, long, boolean)
   */
  private static final long SLOW_WAIT_REPORT_MS     = 2_500;
  /**
   * How long {@link #findLeaderIndex()} waits for an election before answering "no leader". An election in these
   * in-process clusters settles in a second or two; the budget is for the loaded CI runner where the question
   * arrives while one is still in flight.
   */
  private static final long LEADER_ELECTION_TIMEOUT_MS = 30_000;

  /** Probed by {@link #skipShadowedHttpPorts} beside the IPv4 loopback the fixture binds (issue #8330). */
  private static final InetAddress IPV6_LOOPBACK = ipv6Loopback();

  /**
   * How long {@link #awaitReplicationIsCompleted(int)} waits, in total, for a leader to publish an applied index and
   * for the target server to reach it. The 30 s it has always had: unlike {@link #RESYNC_RETRY_TIMEOUT_MS} this
   * budget has never been measured, so issue #7518 only made its give-ups visible - through
   * {@link #logSlowWait(Object, String, long, boolean, long)}, which names THIS budget in the line - and left the
   * number alone until those lines say something about it.
   */
  static final long REPLICATION_CATCH_UP_TIMEOUT_MS = 30_000;

  /**
   * Every port this fixture has handed out, Raft and otherwise, in {@code [0, handedOutCount)}: the ledger that keeps a
   * gRPC or Bolt port of this fixture from ever being handed out again as one of its Raft ports.
   */
  private int[] handedOutPorts = new int[8];
  private int   handedOutCount;
  /** This fixture's Raft ports by server index, drawn on first use and kept for the life of the test instance. */
  private int[] raftPorts      = new int[0];

  /**
   * The Raft port of server {@code index}, drawn free for this test instance rather than pinned to {@code 2434 + index}
   * (issue #8203). When a fixed Raft port is already held - a server lingering from an earlier class, another HA suite
   * on the same machine - Ratis does not throw: it answers the bind failure with {@code System.exit(1)}, which kills
   * the whole failsafe fork and every test left in it.
   * <p>
   * The ports are drawn lazily, on the first call, because {@link #getServerCount()} is not reliable while the fixture
   * is being constructed. They stay the same for the life of the instance, so a restarted node comes back on the port
   * its peers know, and an index beyond {@link #getServerCount()} (a node joining later) extends the allocation without
   * moving anyone.
   */
  protected final synchronized int raftPort(final int index) {
    if (index >= raftPorts.length) {
      final int[] more = allocateFixturePorts(Math.max(getServerCount(), index + 1) - raftPorts.length);
      final int[] grown = Arrays.copyOf(raftPorts, raftPorts.length + more.length);
      System.arraycopy(more, 0, grown, raftPorts.length, more.length);
      raftPorts = grown;
    }
    return raftPorts[index];
  }

  /**
   * {@code count} ports free right now and distinct from every port this fixture has handed out before - its Raft ports
   * included. Fixtures that bind another listener (gRPC, Bolt, ...) take its ports from here rather than from
   * {@code allocateFreePorts} directly: two separate {@code allocateFreePorts} calls cannot see each other's ports
   * once their probe sockets are closed, so a gRPC port and a Raft port of the same cluster could otherwise coincide,
   * and a Raft bind failure exits the JVM.
   */
  protected final synchronized int[] allocateFixturePorts(final int count) {
    final int[] result = new int[count];
    int taken = 0;
    for (int round = 0; taken < count && round < 16; round++)
      for (final int candidate : drawFreePorts(count - taken))
        if (!isHandedOut(candidate) && !contains(result, taken, candidate))
          result[taken++] = candidate;
    if (taken < count)
      throw new IllegalStateException("Cannot find " + count + " free ports distinct from the " + handedOutCount
          + " this fixture already uses");

    if (handedOutCount + count > handedOutPorts.length)
      handedOutPorts = Arrays.copyOf(handedOutPorts, Math.max(handedOutPorts.length * 2, handedOutCount + count));
    System.arraycopy(result, 0, handedOutPorts, handedOutCount, count);
    handedOutCount += count;
    return result;
  }

  /** Where {@link #allocateFixturePorts(int)} draws candidates from: a seam so a test can force a collision. */
  int[] drawFreePorts(final int count) {
    return allocateFreePorts(count);
  }

  private boolean isHandedOut(final int port) {
    return contains(handedOutPorts, handedOutCount, port);
  }

  private static boolean contains(final int[] ports, final int length, final int port) {
    for (int i = 0; i < length; i++)
      if (ports[i] == port)
        return true;
    return false;
  }

  /**
   * Returns the peer ID for a given server index in the test cluster.
   * Matches the host_raftPort format used by {@link RaftHAServer#parsePeerList}.
   */
  protected String peerIdForIndex(final int index) {
    return "localhost_" + raftPort(index);
  }

  /**
   * Returns true if Raft storage directories should be preserved across server stop/start
   * within a single test. Override to true in tests that call {@link #restartServer(int)}.
   * Default is false to match existing test behaviour.
   */
  protected boolean persistentRaftStorage() {
    return false;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    if (persistentRaftStorage())
      config.setValue(GlobalConfiguration.HA_RAFT_PERSIST_STORAGE, true);

    // Disable the health monitor in tests by default. During teardown, servers stop
    // one by one, causing remaining nodes' Ratis to enter CLOSED state. The health
    // monitor would repeatedly restart Ratis (creating new threads each time) until
    // the JVM runs out of native threads. Tests that explicitly need the health
    // monitor (e.g. RaftHealthMonitorRecoveryIT) can override and re-enable it.
    config.setValue(GlobalConfiguration.HA_HEALTH_CHECK_INTERVAL, 0L);

    // Each in-process server needs a unique Raft port. Extract the server index
    // from the server name (e.g., "ArcadeDB_1" → index 1) to look up the port drawn for it.
    final String serverName = config.getValueAsString(GlobalConfiguration.SERVER_NAME);
    final int index = Integer.parseInt(serverName.substring(serverName.lastIndexOf('_') + 1));
    config.setValue(GlobalConfiguration.HA_RAFT_PORT, raftPort(index));

    skipShadowedHttpPorts(config);
  }

  /**
   * Starts the HTTP port range past every port something already answers on, on EITHER loopback family (issue
   * #8330). The fixture binds {@code localhost} as {@code 127.0.0.1}, so a stranger on the IPv6 wildcard leaves the
   * bind free while {@code localhost:<port>} still reaches the stranger for some callers; a peer then probes the
   * stranger for this node's capabilities and the #7511 gate refuses the security seed (server side: #8692). Only
   * the start moves, since a range cannot have holes, and a subclass that pinned one port keeps it.
   */
  private static void skipShadowedHttpPorts(final ContextConfiguration config) {
    final String range = config.getValueAsString(GlobalConfiguration.SERVER_HTTP_INCOMING_PORT);
    final int dash = range.indexOf('-');
    if (dash < 0)
      return;

    final int end = Integer.parseInt(range.substring(dash + 1).trim());
    int start = Integer.parseInt(range.substring(0, dash).trim());
    final int configuredStart = start;
    while (start < end && isAnswered(start))
      ++start;
    if (start != configuredStart)
      LogManager.instance().log(BaseRaftHATest.class, Level.INFO,
          "HTTP ports %d-%d already answer on a loopback address; %s starts its HTTP range at %d", configuredStart,
          start - 1, config.getValueAsString(GlobalConfiguration.SERVER_NAME), start);
    config.setValue(GlobalConfiguration.SERVER_HTTP_INCOMING_PORT, start + "-" + end);
  }

  private static InetAddress ipv6Loopback() {
    try {
      // A literal: parsed, never looked up.
      return InetAddress.getByName("::1");
    } catch (final UnknownHostException e) {
      throw new IllegalStateException(e);
    }
  }

  private static boolean isAnswered(final int port) {
    for (final InetAddress loopback : new InetAddress[] { InetAddress.getLoopbackAddress(), IPV6_LOOPBACK }) {
      try (final Socket socket = new Socket()) {
        socket.connect(new InetSocketAddress(loopback, port), 200);
        return true;
      } catch (final IOException refused) {
        // Nobody on this family, or no such family on this host: either way not a stranger to avoid.
      }
    }
    return false;
  }

  /**
   * Extends the base cleanup to also remove Raft storage directories.
   * This ensures that stale Raft state from a previous test run (e.g. after a crash
   * or forced JVM kill) does not prevent the server from starting up correctly.
   * Within the same test run, {@link #restartServer(int)} preserves the Raft storage
   * because {@link GlobalConfiguration#HA_RAFT_PERSIST_STORAGE} is set to true.
   * <p>
   * NOTE: this method reads {@link GlobalConfiguration#HA_RAFT_STORAGE_DIRECTORY} from
   * the global static config, not from the per-server {@link com.arcadedb.ContextConfiguration}.
   * Subclasses that set {@code HA_RAFT_STORAGE_DIRECTORY} via {@code onServerConfiguration()}
   * must override this method to clean up the custom directory, as shown in
   * {@link RaftStorageDirectoryIT}.
   * <p>
   * Since issue #5272 the default Raft storage lives under the database directory
   * ({@code <databaseDirectory>/.raft-storage}), which {@code super.deleteDatabaseFolders()} already
   * removes; the explicit deletion below additionally cleans the legacy under-root-path location so a
   * stale directory left by an old build does not block startup.
   */
  @Override
  protected void deleteDatabaseFolders() {
    super.deleteDatabaseFolders();
    final String rootPath = GlobalConfiguration.SERVER_ROOT_PATH.getValueAsString();
    if (rootPath == null)
      return;
    for (int i = 0; i < getServerCount(); i++)
      FileUtils.deleteRecursively(new File(rootPath, "raft-storage-" + peerIdForIndex(i)));
  }

  /**
   * The teardown stops every server back to back, so the leader is typically stopped milliseconds after a follower,
   * which still counts as reachable and is picked as the target of the shutdown hand-off (issue #12240): the transfer
   * to a node that is gone costs its whole slice of the budget (2.5 s by default) per test. A test that stops a server
   * itself, before the teardown, still gets the hand-off; only the teardown turns it off.
   */
  @Override
  protected void stopServers() {
    final ArcadeDBServer[] servers = getServers();
    if (servers != null)
      for (final ArcadeDBServer server : servers)
        if (server != null)
          server.getConfiguration().setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, false);
    super.stopServers();
  }

  @Override
  protected String getServerAddresses() {
    // For Raft HA, the server list uses host:raftPort:httpPort so that follower nodes can
    // forward write commands to the leader via HTTP when needed.
    // The HTTP port here is a best-effort hint used before servers start; after startup
    // startServers() patches httpAddresses with the actual bound ports.
    final StringBuilder sb = new StringBuilder();
    for (int i = 0; i < getServerCount(); i++) {
      if (i > 0)
        sb.append(",");
      sb.append("localhost:").append(raftPort(i)).append(":").append(2480 + i);
    }
    return sb.toString();
  }

  @Override
  protected void startServers() {
    super.startServers();
    // Normally a no-op by now: waitAllReplicasAreConnected() already patched. Kept for a subclass that overrides that
    // wait without calling this class's version.
    patchPeerHttpAddressesWithBoundPorts();
  }

  /**
   * Patches every server's httpAddresses map with the ports the HTTP servers actually bound to. This corrects the
   * stale hints of {@link #getServerAddresses()} when dynamic port assignment shifted a server away from its expected
   * port (e.g. port already taken by another process).
   * <p>
   * Runs as soon as the last server has started, from {@link #waitAllReplicasAreConnected()}, and not only once
   * {@code super.startServers()} has returned: that return comes after the bootstrap election has settled, and the
   * election probes every peer at its hinted address. With {@code 2480 + i} held by another process the probe reached
   * that process, or a neighbour of this cluster, and the election chose its source from their state
   * (issue #8548).
   */
  protected void patchPeerHttpAddressesWithBoundPorts() {
    for (int i = 0; i < getServerCount(); i++) {
      final RaftHAPlugin plugin = getRaftPlugin(i);
      if (plugin == null || plugin.getRaftHAServer() == null)
        continue;
      final Map<RaftPeerId, String> httpAddresses = plugin.getRaftHAServer().getHttpAddresses();
      for (int j = 0; j < getServerCount(); j++) {
        // A peer that is down keeps the address it had: a stopped server reports no port to replace it with
        final ArcadeDBServer peer = getServer(j);
        if (peer == null || !peer.isStarted() || peer.getHttpServer() == null || peer.getHttpServer().getPort() <= 0)
          continue;
        final RaftPeerId peerId = RaftPeerId.valueOf(peerIdForIndex(j));
        httpAddresses.put(peerId, "localhost:" + peer.getHttpServer().getPort());
      }
    }
  }

  /**
   * Starts a stopped server again and then patches every node's HTTP-address map with the ports the servers bound.
   * Every restart in a subclass goes through here, never through a bare {@code getServer(i).start()}:
   * {@code HardcodedTestServerPortsTest} flags one.
   * <p>
   * The restarted node builds a fresh {@link RaftHAServer} from the {@code 2480 + i} hints of
   * {@link #getServerAddresses()}, so the patch {@link #startServers()} applied is gone on that node. With 2480 held by
   * another process (a local ArcadeDB, an IDE's server, another worktree's build) every hint names the neighbouring
   * node, and the restarted node's peer HTTP calls reach the wrong peer: a leader-initiated snapshot install asks a
   * neighbour for the leader's state, is refused as answered by the wrong peer, and never completes (issues #8643,
   * #9243). The patch runs once {@code start()} returns, so a peer call fired while it was still running can hit a stale
   * hint once; the callers that matter retry.
   */
  @Override
  protected void startServer(final int serverIndex) {
    super.startServer(serverIndex);
    patchPeerHttpAddressesWithBoundPorts();
  }

  /**
   * Starts a stopped server again WITHOUT patching any node's HTTP-address map, so every node keeps what it has and the
   * restarted node keeps what its {@code HA_SERVER_LIST} declared. Only for a test whose subject is that map, such as
   * one asserting how a node copes with a peer address that a membership change removed (issue #8689). Everything else
   * uses {@link #startServer(int)}.
   */
  protected void startServerKeepingDeclaredPeerHttpAddresses(final int serverIndex) {
    super.startServer(serverIndex);
  }

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Override
  protected HAServerPlugin.SERVER_ROLE getServerRole(final int serverIndex) {
    // With Raft, leader election is automatic; all nodes start as ANY
    return HAServerPlugin.SERVER_ROLE.ANY;
  }

  /**
   * Waits for {@code serverNumber} to apply entries up to the leader's last-applied index, and never fails: see
   * {@link #awaitReplicationIsCompleted(int)} for the answer this discards and for when the wait gives up.
   */
  @Override
  protected void waitForReplicationIsCompleted(final int serverNumber) {
    awaitReplicationIsCompleted(serverNumber);
  }

  /**
   * Waits for {@code serverNumber} to apply entries up to the current leader's last-applied index, and answers
   * whether it saw that happen.
   * <p>
   * {@code false} means the wait did NOT see replication complete, for one of three reasons: no leader published an
   * applied index inside {@link #REPLICATION_CATCH_UP_TIMEOUT_MS}, the server was still behind the leader when that
   * budget ran out, or the wait was interrupted. Each of those also leaves a {@code GAVE UP} line carrying
   * {@link #SLOW_WAIT_MARKER} in the log. The first two used to return exactly like a completed wait - the first
   * without waiting at all and without a line, the second with a bare WARNING the marker grep could not find - so a
   * caller could not tell a lagging follower from a caught-up one (issue #7518).
   * <p>
   * The answer is returned rather than asserted on purpose: ~100 ITs reach this wait through
   * {@link #waitForAllServers()} and {@link #assertClusterConsistency()}, some with a server deliberately stopped,
   * and turning a give-up into a failure there would be a separate decision for each of them. A test whose
   * assertions are only meaningful on a caught-up server can assert on this answer itself.
   * <p>
   * Also answers {@code false}, at once and without a line, when the server is not running: there is nothing to
   * wait for, and every caller in this class already skips a stopped server before asking.
   */
  protected boolean awaitReplicationIsCompleted(final int serverNumber) {
    final RaftHAPlugin plugin = getRaftPlugin(serverNumber);
    if (plugin == null)
      return false;

    return awaitAppliedIndex(this, "replication on server " + serverNumber, this::leaderAppliedIndex,
        () -> appliedIndexOf(plugin), REPLICATION_CATCH_UP_TIMEOUT_MS);
  }

  /**
   * The index {@link #awaitAppliedIndex} reads as "nothing published yet". Ratis numbers its log from 0, so 0 is a
   * real applied index - the first entry - and must not be confused with this; the state machine's initial
   * last-applied index is -1, which this also covers.
   */
  static final long NO_APPLIED_INDEX = -1;

  /**
   * The wait behind {@link #awaitReplicationIsCompleted(int)}, over suppliers rather than over a cluster so that
   * {@code WaitForReplicationIsCompletedTest} can drive each of its exits deterministically.
   * <p>
   * One budget covers both halves: resolving the leader's applied index, then waiting for the target to reach it.
   * The leader half used to have a separate 3 s of its own and then return as though replication had completed,
   * which on a loaded runner is shorter than an election. A supplier answering anything below 0 means "nothing
   * published yet" ({@link #NO_APPLIED_INDEX}).
   *
   * @return whether the target reached the leader's applied index inside {@code budgetMs}
   */
  static boolean awaitAppliedIndex(final Object requester, final String what, final LongSupplier leaderAppliedIndex,
      final LongSupplier appliedIndex, final long budgetMs) {
    final long startMs = System.currentTimeMillis();
    final long deadline = startMs + budgetMs;

    long target = leaderAppliedIndex.getAsLong();
    while (target < 0) {
      if (System.currentTimeMillis() >= deadline || !sleepQuietly(100)) {
        // one last read decides: a host stalled past the deadline may have published meanwhile
        target = leaderAppliedIndex.getAsLong();
        if (target >= 0)
          break;
        logSlowWait(requester, what + " (no leader published an applied index)", System.currentTimeMillis() - startMs,
            false, budgetMs);
        return false;
      }
      target = leaderAppliedIndex.getAsLong();
    }

    long applied = appliedIndex.getAsLong();
    while (applied < target) {
      if (System.currentTimeMillis() >= deadline || !sleepQuietly(100)) {
        // one last read decides: a host stalled past the deadline may have caught up meanwhile (plan 4 final review)
        applied = appliedIndex.getAsLong();
        if (applied >= target)
          break;
        logSlowWait(requester, what + " to leader index " + target + " (still at index " + applied + ")",
            System.currentTimeMillis() - startMs, false, budgetMs);
        return false;
      }
      applied = appliedIndex.getAsLong();
    }
    logSlowWait(requester, what + " to leader index " + target, System.currentTimeMillis() - startMs, true, budgetMs);
    return true;
  }

  /**
   * The current leader's last-applied index, or {@link #NO_APPLIED_INDEX} while no peer reports itself leader or the
   * leader has not published one. Does not wait: {@link #awaitAppliedIndex} owns the budget.
   */
  private long leaderAppliedIndex() {
    final RaftHAPlugin leader = currentLeaderPlugin();
    return leader == null ? NO_APPLIED_INDEX : appliedIndexOf(leader);
  }

  private static long appliedIndexOf(final RaftHAPlugin plugin) {
    final RaftHAServer raftHAServer = plugin.getRaftHAServer();
    if (raftHAServer == null)
      return NO_APPLIED_INDEX;
    final TermIndex termIndex = raftHAServer.getStateMachine().getLastAppliedTermIndex();
    return termIndex == null ? NO_APPLIED_INDEX : termIndex.getIndex();
  }

  @Override
  protected void waitAllReplicasAreConnected() {
    // Every server is up: give each one the HTTP ports its peers really bound before the bootstrap election, which
    // runs once a leader is elected, probes them (issue #8548).
    patchPeerHttpAddressesWithBoundPorts();

    // Wait for a Raft leader to be elected
    final long startMs = System.currentTimeMillis();
    final long deadline = startMs + LEADER_ELECTION_TIMEOUT_MS;
    while (System.currentTimeMillis() < deadline) {
      for (int i = 0; i < getServerCount(); i++) {
        final RaftHAPlugin plugin = getRaftPlugin(i);
        if (plugin != null && plugin.isLeader()) {
          LogManager.instance().log(this, Level.INFO, "Raft leader elected on server %d", i);
          waitForClusterBootstrapToSettle();
          serversSynchronized = true;
          return;
        }
      }
      if (!sleepQuietly(500)) {
        logSlowWait(this, "Raft leader election (interrupted)", System.currentTimeMillis() - startMs, false,
            LEADER_ELECTION_TIMEOUT_MS);
        return;
      }
    }
    // Through the instrument rather than a bare WARNING, so the give-up is found by the same marker grep as every
    // other wait in this class (issue #7518).
    logSlowWait(this, "Raft leader election", System.currentTimeMillis() - startMs, false, LEADER_ELECTION_TIMEOUT_MS);
    // Set true to unblock test setup; individual tests will fail if no leader is actually present.
    serversSynchronized = true;
  }

  /**
   * Second half of the setup gate: an elected leader is not a ready cluster (issue #7259).
   * <p>
   * After the election the leader runs {@code BootstrapElection} on its lifecycle executor - it samples every
   * peer's {@code (fingerprint, lastTxId)} for each database, picks a baseline, and commits one
   * {@code BOOTSTRAP_FINGERPRINT_ENTRY} per database. Every peer whose copy does not match that baseline then
   * <b>replaces its entire database directory</b> with a full snapshot pulled from the leader, inside the
   * {@code applyTransaction} call for that entry. That reinstall is not an exceptional path here: in the CI run
   * that produced #7259 BOTH followers took it, on a fixture whose database directory
   * {@code BaseGraphServerTest.prepareDatabase} had byte-copied from server 0 to every peer before startup
   * (local fp {@code 92f3e044...} against the chosen baseline {@code f7484120...}).
   * <p>
   * Without this gate a test body starts the moment the election finishes and races all of it. In the run that
   * produced issue #7259 the election landed at {@code 12.020}, the baseline was chosen at {@code 12.465} and
   * both followers finished reinstalling at {@code 12.812} / {@code 12.824}, so the test's
   * {@code createVertexType} and its Bolt write both fell inside the window, and one follower came out of it
   * without the type - permanently, and with no error logged on either side.
   * <p>
   * The gate is in two parts, and the first is what makes the second safe to wait on:
   * <ol>
   *   <li>Wait for the leader's bootstrap pass to report a terminal outcome
   *       ({@link RaftHAServer#getLastBootstrapOutcome()}). Anything other than {@code COMMITTED} means the
   *       pass committed nothing, so there is nothing to wait for and the gate returns immediately - a cluster
   *       that disables bootstrap pays no part of the budget. {@code TRANSFERRED} means leadership moved to the
   *       elected source, whose own pass re-runs the protocol, so the gate re-resolves the leader and asks
   *       again.</li>
   *   <li>On {@code COMMITTED}, wait for every started peer's last-applied index to reach the highest applied
   *       index in the cluster. Ratis publishes a peer's applied index only after {@code applyTransaction} has
   *       RETURNED for it, so a peer still downloading and swapping in a snapshot inside that call is still
   *       reported behind - which is exactly the state that must not be released into a test body.</li>
   * </ol>
   * The baseline recorded by {@code ArcadeStateMachine} is deliberately NOT the signal:
   * {@code recordBootstrapBaseline} runs at the TOP of the apply, before {@code installFromLeaderForBootstrap},
   * so a peer answers a non-null baseline while the reinstall it triggered is still in flight. It is also never
   * recorded at all on the "superseded" path, so a null baseline cannot tell "not yet" from "never will".
   * <p>
   * The gate is deliberately NOT an assertion. A cluster on which the pass never reports is a cluster whose
   * tests must keep working: the wait falls through after its budget, and {@link #slowWaitReport} turns that
   * into a GAVE UP line so the case leaves a trace rather than being mistaken for a fast one.
   */
  protected void waitForClusterBootstrapToSettle() {
    final long startMs = System.currentTimeMillis();
    // RESYNC_RETRY_TIMEOUT_MS and not a budget of its own: slowWaitReport names that constant in every line
    // it emits, so a caller that waits on a different one reports a budget it never had. Sharing it is also
    // the right size - the settle took 2.5-7.7 s across the ha-raft bootstrap ITs on a loaded workstation and
    // 804 ms on the CI runner of #7259 - and overshooting costs nothing here, since exhausting the budget
    // falls through rather than failing.
    final long deadline = startMs + RESYNC_RETRY_TIMEOUT_MS;

    final BootstrapElection.Outcome outcome = awaitTerminalBootstrapOutcome(deadline);
    if (outcome == null) {
      // The pass never reported inside the budget. That IS a give-up, and it is reported as one: a line reading
      // "satisfied" here would hide a 15 s burn behind the word the instrument uses for a wait that finished.
      reportSlowWait("cluster bootstrap settle", startMs, false);
      return;
    }
    if (outcome != BootstrapElection.Outcome.COMMITTED) {
      // The pass finished and committed nothing - bootstrap disabled, not first formation, no databases. There
      // is no entry to wait for, so this is a wait that finished, not one that gave up.
      reportSlowWait("cluster bootstrap settle", startMs, true);
      return;
    }

    while (System.currentTimeMillis() < deadline) {
      if (everyStartedServerAppliedTheHighestIndex()) {
        reportSlowWait("cluster bootstrap settle", startMs, true);
        return;
      }
      if (!sleepQuietly(100)) {
        reportSlowWait("cluster bootstrap settle (interrupted)", startMs, false);
        return;
      }
    }
    reportSlowWait("cluster bootstrap settle", startMs, false);
  }

  /**
   * Waits for the leader's bootstrap pass to report an outcome the cluster will not revise, and returns it -
   * or {@code null} when none showed up inside {@code deadline} (or the wait was interrupted).
   * <p>
   * Two outcomes are not terminal for the CLUSTER even though they are terminal for the pass that produced
   * them, and both are waited through rather than returned:
   * <ul>
   *   <li>{@code TRANSFERRED} - the old leader handed leadership to the elected source without committing
   *       anything, and the source's own leader-change callback re-runs the protocol. The loop re-resolves the
   *       leader and reads the new one's outcome.</li>
   *   <li>{@code NOT_LEADER} - the pass found it was no longer leader by the time it ran. The node this loop is
   *       reading IS the leader now, so the pass that matters is a later one that has not finished yet.</li>
   * </ul>
   */
  private BootstrapElection.Outcome awaitTerminalBootstrapOutcome(final long deadline) {
    while (System.currentTimeMillis() < deadline) {
      final RaftHAPlugin leader = currentLeaderPlugin();
      final BootstrapElection.Outcome outcome =
          leader == null ? null : leader.getRaftHAServer().getLastBootstrapOutcome();
      if (outcome != null && outcome != BootstrapElection.Outcome.TRANSFERRED
          && outcome != BootstrapElection.Outcome.NOT_LEADER)
        return outcome;
      if (!sleepQuietly(100))
        return null;
    }
    return null;
  }

  /**
   * The plugin of the peer that currently reports itself leader, or {@code null} while none does. Unlike
   * {@link #findLeaderIndex()} this does not wait: the callers here are already inside their own bounded loop
   * and a nested 30 s wait would make the budget they think they are spending a fiction.
   */
  private RaftHAPlugin currentLeaderPlugin() {
    for (int i = 0; i < getServerCount(); i++) {
      final RaftHAPlugin plugin = getRaftPlugin(i);
      if (plugin != null && plugin.isLeader() && plugin.getRaftHAServer() != null)
        return plugin;
    }
    return null;
  }

  /**
   * Whether every started peer has published an applied index equal to the highest one any started peer
   * publishes. Reads {@code startedServers()} rather than every configured index so a test that deliberately
   * leaves a server down is not held here for the full budget.
   * <p>
   * Comparing the lowest reading against the highest, rather than every reading against the leader's, keeps the
   * answer honest whichever peer is ahead: the reinstalling follower is the one that lags, and it lags whoever
   * applied the bootstrap entry first, which is not always the leader. An empty started set leaves both at their
   * sentinels and compares unequal, which is the safe answer - there is nothing to release a test against.
   */
  private boolean everyStartedServerAppliedTheHighestIndex() {
    long lowest = Long.MAX_VALUE;
    long highest = Long.MIN_VALUE;
    for (final int i : startedServers()) {
      final RaftHAPlugin plugin = getRaftPlugin(i);
      if (plugin == null || plugin.getRaftHAServer() == null)
        return false;
      final TermIndex termIndex = plugin.getRaftHAServer().getStateMachine().getLastAppliedTermIndex();
      if (termIndex == null)
        return false;
      final long applied = termIndex.getIndex();
      if (applied < lowest)
        lowest = applied;
      if (applied > highest)
        highest = applied;
    }
    return lowest == highest;
  }

  /**
   * Sleeps, answering {@code false} when the wait was interrupted so the caller abandons its loop rather than
   * spinning on an already-interrupted thread.
   */
  private static boolean sleepQuietly(final long millis) {
    try {
      Thread.sleep(millis);
      return true;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Returns the RaftHAPlugin from the specified server, or null if not available.
   */
  protected RaftHAPlugin getRaftPlugin(final int serverIndex) {
    if (getServer(serverIndex) == null || !getServer(serverIndex).isStarted())
      return null;
    for (final ServerPlugin plugin : getServer(serverIndex).getPlugins()) {
      if (plugin instanceof RaftHAPlugin raftPlugin)
        return raftPlugin;
    }
    return null;
  }

  /** The index of the server {@code config} belongs to, read from its name ({@code "ArcadeDB_1"} is 1). */
  protected static int serverIndexOf(final ContextConfiguration config) {
    final String serverName = config.getValueAsString(GlobalConfiguration.SERVER_NAME);
    try {
      return Integer.parseInt(serverName.substring(serverName.lastIndexOf('_') + 1));
    } catch (final NumberFormatException e) {
      throw new IllegalStateException("Server name '" + serverName + "' does not end with '_<index>', as the fixture names its servers", e);
    }
  }

  /** {@link #findLeaderIndex()}, failing the test when no leader is elected. */
  protected int requireLeaderIndex() {
    final int leader = findLeaderIndex();
    if (leader < 0)
      throw new AssertionError("a Raft leader must be elected");
    return leader;
  }

  /** The lowest-indexed server that is not {@code leader}. */
  protected int firstFollowerOf(final int leader) {
    for (int i = 0; i < getServerCount(); i++)
      if (i != leader)
        return i;
    throw new IllegalStateException("no follower in a " + getServerCount() + "-node cluster");
  }

  /**
   * Makes follower {@code serverIndex} refuse every write it would forward to the leader, as a same-host cluster that
   * declares no HTTP ports does: with nothing declared, every peer's HTTP address derives to this node's own endpoint,
   * and {@code RaftReplicatedDatabase} refuses the forward with a
   * {@link com.arcadedb.network.binary.ServerIsNotTheLeaderException} naming the leader rather than POSTing the write
   * back to itself (issue #6191). It is the refusal an ordinary client write meets on a follower, which is what a test
   * outside this package needs to drive one through a wire protocol (issue #9870).
   * <p>
   * The capability monitor is paused for the window, since it would learn the real addresses back (issue #9255). Run
   * the returned action, in a {@code finally}, to restore both.
   *
   * @throws IllegalStateException when the leader address the node now resolves is not its own, so the forward would
   *                               not be refused and a test relying on it would pass or fail for another reason
   */
  protected Runnable refuseForwardedWritesOn(final int serverIndex) {
    final RaftHAServer raft = getRaftPlugin(serverIndex).getRaftHAServer();
    // The live map, a ConcurrentHashMap: clearing and refilling it while forwarding threads resolve addresses is safe
    final Map<RaftPeerId, String> httpAddresses = raft.getHttpAddresses();
    final Map<RaftPeerId, String> declared = new HashMap<>(httpAddresses);
    raft.stopCapabilityMonitor();
    httpAddresses.clear();
    final Runnable restore = () -> {
      httpAddresses.putAll(declared);
      raft.startCapabilityMonitor();
    };
    if (raft.isLeader() || !raft.isOwnHttpAddress(raft.getLeaderHttpAddress())) {
      restore.run();
      throw new IllegalStateException("Server " + serverIndex + " does not resolve the leader to its own HTTP address (leader="
          + raft.getLeaderName() + ", resolved=" + raft.getLeaderHttpAddress() + "): its forwards would not be refused");
    }
    return restore;
  }

  /**
   * Quarantines {@code databaseName} on a server as an apply error would, for a test outside this package that needs a
   * quarantine standing (issue #9449, the gRPC override). The state machine's writer is package-private.
   */
  protected void quarantineDatabase(final int serverIndex, final String databaseName) {
    getRaftPlugin(serverIndex).getRaftHAServer().getStateMachine()
        .markStateDiverged(databaseName, DivergenceCause.APPLY_ERROR);
  }

  /** Whether {@code databaseName} is quarantined on a server; see {@link #quarantineDatabase(int, String)}. */
  protected boolean isDatabaseQuarantined(final int serverIndex, final String databaseName) {
    return getRaftPlugin(serverIndex).getRaftHAServer().getStateMachine().isDatabaseDiverged(databaseName);
  }

  /**
   * Publishes the node-wide stale-snapshot read floor of issue #6111 on a server, as {@code reinitialize()} does when the
   * snapshot marker runs ahead of the persisted applied index, for a test outside this package that needs one standing
   * (issue #9498, the gRPC override). Only {@code reinitialize()} raises it in production, and a live server cannot be
   * made to restart onto a stale marker from a test, so it goes through the state machine's test hook.
   */
  protected void raiseStaleSnapshotFloor(final int serverIndex, final long floor) {
    getRaftPlugin(serverIndex).getRaftHAServer().getStateMachine().publishStaleSnapshotFloor(floor);
  }

  /** The node-wide stale-snapshot read floor of a server, {@code -1} when none stands; see {@link #raiseStaleSnapshotFloor}. */
  protected long getStaleSnapshotFloor(final int serverIndex) {
    return getRaftPlugin(serverIndex).getRaftHAServer().getStateMachine().getStaleSnapshotAppliedFloor();
  }

  /**
   * Ensures the replicas about to be compared have caught up, then compares them. The base {@code endTest()}
   * calls the comparison directly, without a Raft-aware wait.
   * <p>
   * The wait covers exactly {@link #getServerToCheck()} - the servers the comparison will look at - rather than
   * every configured one. The two sets differ only for a test that takes a server out of the Raft group
   * ({@code DynamicMembershipTest}): a peer that is no longer a member never applies another entry, so waiting
   * for it to reach the leader's last-applied index can only burn the full 30 s budget per evicted server and
   * then log a timeout, and comparing it can only report the divergence the eviction was asking for. Both are
   * charged to {@code endTest}, which is the wrong place to read about a peer some earlier line removed on
   * purpose (issue #6267).
   */
  @Override
  protected void checkDatabasesAreIdentical() {
    for (final int i : getServerToCheck())
      if (getServer(i) != null && getServer(i).isStarted())
        waitForReplicationIsCompleted(i);
    super.checkDatabasesAreIdentical();
  }

  /**
   * The subset of server indexes {@code keep} accepts, in index order, as the {@code int[]}
   * {@link #getServerToCheck()} is declared to return. The one place that turns a per-server predicate into that
   * array, so an override does not have to hand-roll the two-pass count-then-fill each time.
   */
  protected int[] serversMatching(final IntPredicate keep) {
    final int count = getServerCount();
    final int[] buffer = new int[count];
    int found = 0;
    for (int i = 0; i < count; i++)
      if (keep.test(i))
        buffer[found++] = i;
    return found == count ? buffer : Arrays.copyOf(buffer, found);
  }

  /**
   * The servers that are currently running. The default set for a test that deliberately stops one: a stopped
   * server has no database to compare, and nothing to wait for.
   */
  protected int[] startedServers() {
    return serversMatching(i -> getServer(i) != null && getServer(i).isStarted());
  }

  /**
   * Waits for every running server in the cluster to apply entries up to the current
   * leader's last-applied index. Use this after a write before reading from all servers
   * to avoid timing windows where Raft followers haven't applied the entries yet.
   */
  protected void waitForAllServers() {
    for (int i = 0; i < getServerCount(); i++) {
      if (getServer(i) != null && getServer(i).isStarted())
        waitForReplicationIsCompleted(i);
    }
  }

  /**
   * Waits for replication to propagate across the cluster, then verifies
   * that all server databases are identical.
   */
  protected void assertClusterConsistency() {
    for (int i = 0; i < getServerCount(); i++) {
      if (getServer(i) != null && getServer(i).isStarted())
        waitForReplicationIsCompleted(i);
    }
    checkDatabasesAreIdentical();
  }

  /**
   * Returns the index of the current Raft leader, waiting up to {@link #LEADER_ELECTION_TIMEOUT_MS} for one, or
   * -1 if none is elected within it.
   * <p>
   * It used to sample once and return -1 the instant it was called during a leaderless window - between the
   * cluster starting and the first election, or across a term change. Nearly every caller then asserts
   * {@code isGreaterThanOrEqualTo(0)} with "a Raft leader must be elected", which on a loaded machine fails in a
   * different test method on every run: not a leaderless cluster, a question asked half a second early. Seven
   * call sites had already wrapped it in an {@code await().until(() -> findLeaderIndex() >= 0)} of their own,
   * one test at a time; waiting here is that workaround made general.
   * <p>
   * No caller asserts a negative result - none of the ~100 tests that use it expects a leaderless cluster - so
   * waiting changes no test's meaning, only how long the answer takes when the answer is "not yet". A cluster
   * that genuinely has no leader still costs the full budget once, at the end of which the caller fails exactly
   * as it did before.
   */
  protected int findLeaderIndex() {
    final long deadline = System.currentTimeMillis() + LEADER_ELECTION_TIMEOUT_MS;
    while (true) {
      for (int i = 0; i < getServerCount(); i++) {
        final RaftHAPlugin plugin = getRaftPlugin(i);
        if (plugin != null && plugin.isLeader())
          return i;
      }
      if (System.currentTimeMillis() >= deadline)
        return -1;
      try {
        Thread.sleep(100);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return -1;
      }
    }
  }

  /**
   * Stops server {@code serverIndex} then immediately restarts it using the same
   * {@link com.arcadedb.server.ArcadeDBServer} instance and configuration. Waits for replication to
   * catch up before returning.
   * <p>
   * Only valid when {@link #persistentRaftStorage()} returns true; otherwise Raft
   * storage is deleted on restart and the peer cannot rejoin the same group.
   */
  protected void restartServer(final int serverIndex) {
    if (getServer(serverIndex).isStarted()) {
      LogManager.instance().log(this, Level.INFO, "TEST: Stopping server %d for restart", serverIndex);
      getServer(serverIndex).stop();
    }

    // Brief pause to allow the OS to release the gRPC port
    try {
      Thread.sleep(2_000);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return;
    }

    LogManager.instance().log(this, Level.INFO, "TEST: Starting server %d again", serverIndex);
    startServer(serverIndex);

    // Wait for the restarted peer to catch up to the current leader's last applied index. The line says which
    // happened: "caught up" after a wait that gave up was the same lie issue #7518 removed from the wait itself.
    if (awaitReplicationIsCompleted(serverIndex))
      LogManager.instance().log(this, Level.INFO, "TEST: Server %d restarted and caught up", serverIndex);
    else
      LogManager.instance().log(this, Level.WARNING, "TEST: Server %d restarted but did NOT catch up to the leader", serverIndex);
  }

  /**
   * Runs {@code operation} against a freshly resolved handle for server {@code serverIndex}'s database, retrying
   * with another freshly resolved handle while {@code operation} throws {@link DatabaseIsClosedException} - the
   * shape a snapshot-reinstall resync leaves when it closes and reinstalls the database out from under a handle
   * resolved (or held) before the resync ran (issue #5977).
   * <p>
   * Three independent HA ITs hit this once each: two reinvented this exact resolve-and-retry shape ad hoc
   * (#5492 and #5655, now in {@code InnerDatabaseCommitReplicationIT}) and a third
   * had no defense at all (#5492 schema callback, also there, and {@code RaftReadConsistencyBookmarkIT}). This is
   * the shared version, so a new HA IT that queries a follower shortly after inducing a resync gets it for free
   * instead of needing to know the trap exists.
   * <p>
   * {@code operation} must resolve nothing itself but the {@code Database} handed to it - it must not close over
   * a handle obtained outside this method, or the retry cannot help it. A simpler "wait for any in-flight resync
   * to finish, then resolve once" helper is not enough: the resync can start in the gap between that wait check
   * and the use that follows it, so retrying on the actual failure is the only shape that is not itself racy.
   */
  protected <T> T withResyncRetry(final int serverIndex, final Function<Database, T> operation) {
    final long start = System.currentTimeMillis();
    final long deadline = start + RESYNC_RETRY_TIMEOUT_MS;
    while (true) {
      final Database db = getServerDatabase(serverIndex, getDatabaseName());
      try {
        final T result = operation.apply(db);
        reportSlowWait("withResyncRetry on server " + serverIndex, start, true);
        return result;
      } catch (final DatabaseIsClosedException e) {
        if (System.currentTimeMillis() >= deadline) {
          reportSlowWait("withResyncRetry on server " + serverIndex, start, false);
          throw e;
        }
        LogManager.instance().log(this, Level.INFO,
            "TEST: database '%s' on server %d closed mid-operation (snapshot-reinstall resync); retrying with a fresh handle",
            getDatabaseName(), serverIndex);
        try {
          Thread.sleep(250);
        } catch (final InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(ie);
        }
      }
    }
  }

  /**
   * Counts the records of the type through a freshly resolved database handle. {@code count(@rid)}: every record, whatever
   * properties it has ({@code count(id)} skipped the records without an {@code id}, so a type without that property counted 0),
   * and not {@code count(*)}, which reads a cached per-bucket counter, the wrong tool when the question is whether the pages
   * themselves arrived. A single attempt - no retry of its own - so a {@link DatabaseIsClosedException} propagates to the
   * caller, which is what {@link #awaitCountOn} relies on to treat a resync window as "try again shortly"
   * rather than a hard failure.
   */
  protected long countOn(final int serverIndex, final String typeName) {
    final Database db = getServerDatabase(serverIndex, getDatabaseName());
    return ((Number) db.command("sql", "SELECT count(@rid) AS cnt FROM " + typeName).next().getProperty("cnt")).longValue();
  }

  /**
   * Polls {@code supplier} until it returns {@code expected} or the deadline passes, then returns whatever was
   * last read successfully.
   * <p>
   * On timeout it deliberately returns that last good reading rather than a sentinel, so the assertion reports
   * the state the follower is actually stuck in - {@code but was: 0L}, the write never arrived - instead of a
   * {@code -1L} that says only "the helper gave up" and hides which of the two happened. {@code -1} survives to
   * the assertion only when every single attempt threw, which is itself the distinct diagnosis: the follower
   * never became queryable at all.
   */
  protected long awaitValue(final long expected, final LongSupplier supplier) throws InterruptedException {
    final long start = System.currentTimeMillis();
    final long deadline = start + RESYNC_RETRY_TIMEOUT_MS;
    long lastRead = -1;
    while (System.currentTimeMillis() < deadline) {
      try {
        lastRead = supplier.getAsLong();
        if (lastRead == expected) {
          reportSlowWait("awaitValue(" + expected + ")", start, true);
          return lastRead;
        }
      } catch (final RuntimeException e) {
        // Mid-resync the database is closed and being reinstalled; keep polling until the deadline. The
        // previous good reading is kept: it describes the follower better than the fact that one poll hit a
        // resync window.
      }
      Thread.sleep(250);
    }
    reportSlowWait("awaitValue(" + expected + ")", start, false);
    return lastRead;
  }

  protected long awaitCountOn(final int serverIndex, final String typeName, final long expected) throws InterruptedException {
    return awaitValue(expected, () -> countOn(serverIndex, typeName));
  }

  /**
   * The one fixed token every slow-wait report carries, so that collecting this instrument's evidence out of a
   * CI log is a grep for a literal string rather than for a sentence somebody may since have reworded.
   * <p>
   * It is here because the absence of it cost issue #6343 a false reading. That issue asked, in as many words,
   * for "the {@code SLOW WAIT} lines" from the runs on main - and there were none, in forty full runs. The
   * conclusion that no wait had been slow happened to be the true one, but the grep could not have said
   * otherwise: no line this instrument has ever emitted contained the string {@code SLOW WAIT}. A report
   * nobody can search for by name is a report that reads as silence, and silence is exactly the answer the
   * evidence-gathering step is trying to distinguish a finding from. The marker makes the two distinguishable
   * again, and {@code SlowWaitInstrumentTest} is what keeps them that way.
   */
  static final String SLOW_WAIT_MARKER = "TEST SLOW WAIT:";

  /**
   * Builds the line {@link #logSlowWait} emits, or returns {@code null} when the wait was not slow enough to
   * be worth one. Split out from the logging so the threshold decision and the wording of the report can be
   * asserted by a plain unit test without standing a three-node cluster up to provoke a slow wait - which is
   * what a test would otherwise have to do, and could not do reliably.
   * <p>
   * A budget that is never exhausted leaves no evidence of how much of it was needed, which is exactly why the
   * old 120 s stood on a suspicion rather than on a measurement (issue #6221): a wait that satisfies in 300 ms
   * and one that satisfies at 95 s are indistinguishable in a green run. Nine runs of silence took it to 30 s
   * (issue #6267) and forty more took it to 15 s (issue #6343). From here the instrument's job changes from
   * proposing cuts to catching regressions: see {@link #RESYNC_RETRY_TIMEOUT_MS}.
   * <p>
   * Logged, not asserted: a slow wait is not a failure, and a test that failed the moment a CI runner was busy
   * would be a worse trade than the timeout it was meant to justify.
   */
  static String slowWaitReport(final String what, final long elapsedMs, final boolean satisfied) {
    return slowWaitReport(what, elapsedMs, satisfied, RESYNC_RETRY_TIMEOUT_MS);
  }

  /**
   * {@link #slowWaitReport(String, long, boolean)} for a wait whose budget is not {@link #RESYNC_RETRY_TIMEOUT_MS}:
   * the line names the budget, so a wait reporting through the instrument must pass its own or the comparison the
   * line exists for is against a number it never had.
   * <p>
   * A give-up is reported whatever its elapsed time. The threshold keeps ordinary satisfied waits out of the log;
   * a wait that did not see what it was waiting for - out of budget, no leader to wait on, interrupted - is a
   * finding however fast it happened (issue #7518).
   */
  static String slowWaitReport(final String what, final long elapsedMs, final boolean satisfied, final long budgetMs) {
    if (satisfied && elapsedMs < SLOW_WAIT_REPORT_MS)
      return null;
    // The issue number, and nothing else editorial: what a line means belongs in the javadoc on
    // RESYNC_RETRY_TIMEOUT_MS, which is where somebody reading one will end up anyway, and not repeated in every
    // occurrence of it in a CI log. Everything here is load-bearing for a grep or for the reader of a single
    // line - the marker, which wait, how long, and out of how much.
    return "%s %s %s after %d ms of the %d ms budget (issue #6343)".formatted(
        SLOW_WAIT_MARKER, what, satisfied ? "satisfied" : "GAVE UP", elapsedMs, budgetMs);
  }

  private void reportSlowWait(final String what, final long startMs, final boolean satisfied) {
    logSlowWait(this, what, System.currentTimeMillis() - startMs, satisfied);
  }

  /**
   * Emits the report, if there is one to emit. Takes the requester rather than reading {@code this} so that
   * {@code SlowWaitInstrumentTest} can drive the real logging path - the one that decides whether the marker
   * survives into a CI log - without standing up the three-node cluster it would otherwise take to provoke a
   * slow wait.
   */
  static void logSlowWait(final Object requester, final String what, final long elapsedMs, final boolean satisfied) {
    logSlowWait(requester, what, elapsedMs, satisfied, RESYNC_RETRY_TIMEOUT_MS);
  }

  /**
   * {@link #logSlowWait(Object, String, long, boolean)} for a wait with a budget of its own; see
   * {@link #slowWaitReport(String, long, boolean, long)}.
   */
  static void logSlowWait(final Object requester, final String what, final long elapsedMs, final boolean satisfied,
      final long budgetMs) {
    final String report = slowWaitReport(what, elapsedMs, satisfied, budgetMs);
    if (report != null)
      // "%s" with the report as the argument, not the report as the format string: `what` is caller-supplied
      // and a stray % in it would turn the instrument into a formatting error instead of a report.
      LogManager.instance().log(requester, Level.WARNING, "%s", report);
  }

  /**
   * The index of the last entry in {@code server}'s Raft log, committed or not, so an entry still in flight is not
   * missed by a later {@link #securityEntriesInLogAfter(RaftHAServer, long)}.
   */
  protected static long lastRaftLogIndex(final RaftHAServer server) throws Exception {
    return server.getRaftDivision().getRaftLog().getLastEntryTermIndex().getIndex();
  }

  /**
   * The security entries (users, groups, API tokens) in {@code server}'s Raft log after {@code afterIndex}, up to its
   * last entry, as {@code "index:TYPE"}.
   * <p>
   * The way to tell "the leader seeded the security documents" apart from "the leader wrote nothing" (issue #8455):
   * the raw applied index cannot, because the cluster commits entries of its own in the same window, and an index
   * that moved by one says nothing about which kind of entry moved it.
   * <p>
   * Read {@code afterIndex} once the cluster is quiet on the security front: a startup seed still in flight when it is
   * read lands after it and is reported here too. That fails loudly (a false red), never silently.
   */
  protected static List<String> securityEntriesInLogAfter(final RaftHAServer server, final long afterIndex)
      throws Exception {
    final RaftLog log = server.getRaftDivision().getRaftLog();
    final long last = log.getLastEntryTermIndex().getIndex();
    final List<String> found = new ArrayList<>();
    for (long i = afterIndex + 1; i <= last; i++) {
      final LogEntryProto entry = log.get(i);
      if (entry == null)
        throw new IllegalStateException(
            "Raft log entry " + i + " of the scanned range (" + afterIndex + ", " + last + "] is no longer readable (purged?)");
      if (!entry.hasStateMachineLogEntry())
        continue;
      final ByteString data = entry.getStateMachineLogEntry().getLogData();
      if (data.isEmpty())
        continue;
      final RaftLogEntryType type = RaftLogEntryType.fromId(data.byteAt(0));
      // By name, so a security entry type added later is caught without anyone remembering to list it here.
      if (type != null && type.name().startsWith("SECURITY_"))
        found.add(i + ":" + type);
    }
    return found;
  }

  /** Whether the entry {@code appended} at its index and term is no longer what {@code server}'s log holds there. */
  protected static boolean isTruncated(final RaftHAServer server, final LogEntryProto appended) {
    try {
      final LogEntryProto current = server.getRaftDivision().getRaftLog().get(appended.getIndex());
      return current != null && current.getTerm() != appended.getTerm();
    } catch (final Exception e) {
      LogManager.instance().log(BaseRaftHATest.class, Level.FINE,
          "TEST: cannot read Raft log entry %d: %s", appended.getIndex(), e.getMessage());
      return false;
    }
  }

  /** Waits until the security of every server satisfies {@code condition}. */
  protected void awaitOnEveryServer(final Predicate<ServerSecurity> condition, final String what) {
    await().alias(what).atMost(30, TimeUnit.SECONDS).until(() -> {
      for (int i = 0; i < getServerCount(); i++)
        if (!condition.test(getServer(i).getSecurity()))
          return false;
      return true;
    });
  }

  /** The {@code Authorization} header of HTTP Basic. */
  protected static String basicAuthorization(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }
}
