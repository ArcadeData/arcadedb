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
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.DatabaseIdleCloser;
import com.arcadedb.server.DatabaseIdleCloser.KeepOpen;
import com.arcadedb.server.ServerControlPlane;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15621: on a cluster, {@code arcadedb.server.databaseIdleTimeout} and {@code arcadedb.server.maxOpenDatabases} close the
 * copies nobody uses, each node on its own clock, and applying an entry reopens them. No entry may be lost, no copy quarantined and
 * no peer told that a database closed for idleness is gone. The checks are driven directly: the scheduled one waits an hour.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Timeout(300)
class IdleReplicatedDatabaseCloseIT extends BaseRaftHATest {
  private static final String TYPE = "Idle15621";

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected boolean persistentRaftStorage() {
    return true;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.SERVER_DATABASE_IDLE_CHECK_INTERVAL, TimeUnit.HOURS.toMillis(1));
    config.setValue(GlobalConfiguration.SERVER_QUERY_WARM_UP, false);
  }

  /** Idle on every node, the leader included: the next write opens it again everywhere, through the apply on the followers. */
  @Test
  void aWriteReopensADatabaseEveryNodeClosed() throws Exception {
    final int leader = requireLeaderIndex();
    createType(getDatabaseName());
    write(getDatabaseName(), 0, 10);
    waitForAllServers();

    closeOnEveryNode(getDatabaseName());
    for (int i = 0; i < getServerCount(); i++) {
      assertThat(getServer(i).getAvailableDatabaseNames()).as("still listed on server " + i).contains(getDatabaseName());
      assertThat(getServer(i).isDatabaseOpenOrIdle(getDatabaseName())).as("still held by server " + i).isTrue();
      assertThat(getRaftPlugin(i).getRaftHAServer().getStateMachine().isResyncInProgress()).as("server " + i + " is ready").isFalse();
    }
    assertThat(databasesReportedBy(leader)).as("the cluster status still lists it").contains(getDatabaseName());

    write(getDatabaseName(), 10, 10);
    waitForAllServers();

    for (int i = 0; i < getServerCount(); i++) {
      // Asked before any read: on a follower only the apply can have opened it
      assertThat(getServer(i).existsDatabase(getDatabaseName())).as("reopened on server " + i).isTrue();
      assertThat(getServer(i).getDatabaseIdleCloser().getReopens()).as("reopens of server " + i).isEqualTo(1);
      assertThat(countOn(i, TYPE)).isEqualTo(20);
    }
    assertHealthy(getDatabaseName());
    assertClusterConsistency();
  }

  /** A write sent to a follower, when neither it nor the leader has the database open. */
  @Test
  void aWriteThroughAFollowerReopensTheDatabaseOnTheLeader() throws Exception {
    final int follower = firstFollowerOf(requireLeaderIndex());
    createType(getDatabaseName());
    waitForAllServers();
    closeOnEveryNode(getDatabaseName());

    final JSONObject answer = post(follower, "/api/v1/command/" + getDatabaseName(),
        new JSONObject().put("language", "sql").put("command", "INSERT INTO " + TYPE + " SET idx = 1"));
    assertThat(answer.getJSONArray("result").length()).isEqualTo(1);

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(countOn(i, TYPE)).isEqualTo(1);
    assertHealthy(getDatabaseName());
  }

  /** Reads keep a copy open where they run and nowhere else; applying a write counts as a use of the copy. */
  @Test
  void readsKeepTheirOwnCopyOpenAndAppliesCountAsUse() throws Exception {
    final int leader = requireLeaderIndex();
    final int reader = firstFollowerOf(leader);
    final int quiet = 3 - leader - reader;
    createType(getDatabaseName());
    write(getDatabaseName(), 0, 1);
    waitForAllServers();

    final DatabaseIdleCloser readerCloser = getServer(reader).getDatabaseIdleCloser();
    idleTimeout(reader, 1);
    readerCloser.check();
    for (int i = 0; i < 5; i++) {
      Thread.sleep(5);
      countOn(reader, TYPE);
      assertThat(readerCloser.check()).as("a read since the last check").isZero();
    }
    assertThat(closeIdle(quiet, getDatabaseName())).as("no read here").isTrue();
    assertThat(getServer(reader).existsDatabase(getDatabaseName())).isTrue();

    // A write opens the closed copy, and each one applied since the last check keeps it open
    final DatabaseIdleCloser quietCloser = getServer(quiet).getDatabaseIdleCloser();
    for (int i = 1; i <= 5; i++) {
      write(getDatabaseName(), i, 1);
      waitForAllServers();
      assertThat(getServer(quiet).existsDatabase(getDatabaseName())).isTrue();
      assertThat(quietCloser.check()).as("an entry applied since the last check").isZero();
      Thread.sleep(5);
    }
    assertThat(quietCloser.getReopens()).isEqualTo(1);
    assertThat(countOn(quiet, TYPE)).isEqualTo(6);
  }

  /** Every node looks for a database to close all the time, a 1 ms timeout, while writes with short pauses arrive. */
  @Test
  void closesRacingWithAppliesLoseNothing() throws Exception {
    createType(getDatabaseName());
    waitForAllServers();

    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicInteger closes = new AtomicInteger();
    final List<Throwable> failures = new ArrayList<>();
    final List<Thread> closers = new ArrayList<>();
    for (int i = 0; i < getServerCount(); i++) {
      idleTimeout(i, 1);
      final DatabaseIdleCloser closer = getServer(i).getDatabaseIdleCloser();
      final Thread thread = new Thread(() -> {
        try {
          while (!stop.get()) {
            closes.addAndGet(closer.check());
            Thread.sleep(1);
          }
        } catch (final Throwable e) {
          synchronized (failures) {
            failures.add(e);
          }
        }
      }, "idle-closer-" + i);
      closers.add(thread);
      thread.start();
    }

    final int total = 150;
    try {
      for (int i = 0; i < total; i++) {
        write(getDatabaseName(), i, 1);
        // From no pause, an apply over an open copy, to one long enough for every node to close it
        Thread.sleep(i % 10 * 2L);
      }
    } finally {
      stop.set(true);
      for (final Thread thread : closers)
        thread.join(30_000);
    }
    for (int i = 0; i < getServerCount(); i++)
      idleTimeout(i, 0);

    assertThat(failures).isEmpty();
    LogManager.instance().log(this, Level.INFO, "TEST: %d closes over %d writes", closes.get(), total);
    assertThat(closes.get()).as("the closes must have raced with the writes").isGreaterThan(10);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(countOn(i, TYPE)).as("records on server " + i).isEqualTo(total);
    assertHealthy(getDatabaseName());
    assertClusterConsistency();
  }

  /**
   * The leader closed the database too: it still serves it to a follower that resyncs. Answered "not found", the follower would
   * mark its own closed copy unverified and refuse to open it for good.
   */
  @Test
  void aResyncIsServedByALeaderThatClosedTheDatabase() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createType(getDatabaseName());
    write(getDatabaseName(), 0, 25);
    waitForAllServers();
    closeOnEveryNode(getDatabaseName());

    assertThat(post(follower, "/api/v1/cluster/resync/" + getDatabaseName(), null).getString("result", "")).contains(
        "resynced from leader");

    assertThat(SnapshotInstaller.isUnverifiedClosedCopy(getServer(follower), getDatabaseName())).isFalse();
    assertThat(countOn(follower, TYPE)).isEqualTo(25);

    // The full resync, which lists the copies closed on the node itself
    closeOnEveryNode(getDatabaseName());
    final RaftHAServer raft = getRaftPlugin(follower).getRaftHAServer();
    final ArcadeStateMachine stateMachine = raft.getStateMachine();
    stateMachine.resync.downloadAllDatabasesFrom(PeerDialAddress.resolve(raft, raft.getLeaderId(), "leader"), raft.getClusterToken());
    assertThat(SnapshotInstaller.isUnverifiedClosedCopy(getServer(follower), getDatabaseName())).isFalse();

    write(getDatabaseName(), 25, 5);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(countOn(i, TYPE)).isEqualTo(30);
    assertHealthy(getDatabaseName());
    assertClusterConsistency();
  }

  /** What the leader answers the peers that ask which databases it holds, whose copy it serves, and what is in it. */
  @Test
  void aLeaderAnswersForADatabaseItClosed() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createType(getDatabaseName());
    waitForAllServers();
    closeOnEveryNode(getDatabaseName());

    assertThat(names(PostBootstrapStateHandler.localDatabaseNames(getServer(leader)))).contains(getDatabaseName());
    assertThat(getServer(leader).existsDatabase(getDatabaseName())).as("naming it does not open it").isFalse();

    assertThat(post(leader, "/api/v1/cluster/verify/" + getDatabaseName(), null).getJSONObject("result")
        .getString("overallStatus", "")).isEqualTo("ALL_CONSISTENT");
    assertThat(getServer(follower).existsDatabase(getDatabaseName())).as("checked, so opened, on the follower").isTrue();

    // One an operator closed is not in service: unlike the idle close, that one is meant
    new ServerControlPlane(getServer(leader)).closeDatabase(getDatabaseName());
    assertThat(getServer(leader).isDatabaseOpenOrIdle(getDatabaseName())).isFalse();
    assertThat(names(PostBootstrapStateHandler.localDatabaseNames(getServer(leader)))).doesNotContain(getDatabaseName());
    new ServerControlPlane(getServer(leader)).openDatabase(getDatabaseName());
  }

  /** A checkpoint taken over a closed database is one the node can restart from, and what it missed while down is replayed. */
  @Test
  void aRestartReplaysOverACheckpointTakenWithTheDatabaseClosed() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    createType(getDatabaseName());
    write(getDatabaseName(), 0, 20);
    waitForAllServers();
    closeOnEveryNode(getDatabaseName());

    final RaftHAServer raft = getRaftPlugin(follower).getRaftHAServer();
    assertThat(raft.takeLocalSnapshot(1L)).as("the checkpoint is not held back by the closed database").isPositive();
    assertThat(getServer(follower).existsDatabase(getDatabaseName())).as("nor does it open it").isFalse();

    getServer(follower).stop();
    write(getDatabaseName(), 20, 20);
    restartServer(follower);

    for (int i = 0; i < getServerCount(); i++)
      assertThat(awaitCountOn(i, TYPE, 40)).as("records on server " + i).isEqualTo(40);
    assertHealthy(getDatabaseName());
    assertClusterConsistency();
  }

  /** A copy that is quarantined, that a schema change is open on, or that is being shipped is not closed. */
  @Test
  void aCopyThisNodeNeedsOpenIsNotClosed() throws Exception {
    final int leader = requireLeaderIndex();
    createType(getDatabaseName());
    waitForAllServers();
    final ArcadeStateMachine stateMachine = getRaftPlugin(leader).getRaftHAServer().getStateMachine();

    try (final KeepOpen ignored = getServer(leader).getDatabaseIdleCloser().keepOpen(getDatabaseName())) {
      assertThat(closeIdle(leader, getDatabaseName())).as("kept open").isFalse();
    }

    stateMachine.exclusiveWindows.beginLeaderExclusive(getDatabaseName(), 1_000L);
    try {
      assertThat(closeIdle(leader, getDatabaseName())).as("in an exclusive window").isFalse();
    } finally {
      stateMachine.exclusiveWindows.endLeaderExclusive(getDatabaseName());
    }

    stateMachine.divergedDatabases.put(getDatabaseName(), DivergenceCause.APPLY_ERROR);
    try {
      assertThat(closeIdle(leader, getDatabaseName())).as("quarantined").isFalse();
    } finally {
      stateMachine.divergedDatabases.remove(getDatabaseName());
    }

    // The lock the apply thread holds for the whole of an entry
    final Thread applying = new Thread(() -> stateMachine.installApplyGate(getDatabaseName()).lock());
    applying.start();
    applying.join();
    try {
      assertThat(closeIdle(leader, getDatabaseName())).as("an entry is being applied").isFalse();
    } finally {
      stateMachine.replacement.installApplyGates.remove(getDatabaseName());
    }

    assertThat(closeIdle(leader, getDatabaseName())).as("nothing holds it any more").isTrue();
  }

  /** A database closed on every node is dropped, and created again under its name, like an open one. */
  @Test
  void aClosedDatabaseIsDroppedAndCreatedAgain() throws Exception {
    final int leader = requireLeaderIndex();
    final String name = "idle15621drop";
    create(leader, name);
    write(name, 0, 5);
    waitForAllServers();
    closeOnEveryNode(name);

    new ServerControlPlane(getServer(leader)).dropDatabase(name);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(getServer(i).isDatabaseOpenOrIdle(name)).as("dropped on server " + i).isFalse();

    create(leader, name);
    write(name, 0, 3);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(count(i, name)).isEqualTo(3);
    new ServerControlPlane(getServer(leader)).dropDatabase(name);
    waitForAllServers();
  }

  /**
   * More databases than the cap, written in rotation: almost every write finds its database closed on every node, and the apply
   * thread, one for all of them, opens it. Reports what each of those opens costs.
   */
  @Test
  void rotatingWritesOverMoreDatabasesThanTheCap() throws Exception {
    final int databases = 10;
    final int cap = 3;
    final int rounds = 6;
    final int leader = requireLeaderIndex();
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    Metrics.addRegistry(registry);
    final List<String> names = new ArrayList<>();
    try {
      for (int d = 0; d < databases; d++) {
        names.add("idle15621n" + d);
        create(leader, names.get(d));
      }
      waitForAllServers();

      for (int i = 0; i < getServerCount(); i++) {
        final ContextConfiguration configuration = getServer(i).getConfiguration();
        configuration.setValue(GlobalConfiguration.SERVER_MAX_OPEN_DATABASES, cap);
        configuration.setValue(GlobalConfiguration.SERVER_DATABASE_IDLE_MAX_CLOSES_PER_CHECK, 0);
      }
      for (int round = 0; round < rounds; round++)
        for (final String name : names) {
          write(name, round, 1);
          for (int i = 0; i < getServerCount(); i++)
            getServer(i).getDatabaseIdleCloser().check();
        }
      waitForAllServers();

      for (int i = 0; i < getServerCount(); i++) {
        getServer(i).getConfiguration().setValue(GlobalConfiguration.SERVER_MAX_OPEN_DATABASES, 0);
        assertThat(getServer(i).getDatabaseIdleCloser().getCapCloses()).as("closes of server " + i).isGreaterThan(databases);
        for (final String name : names)
          assertThat(count(i, name)).as(name + " on server " + i).isEqualTo(rounds);
      }
      for (final String name : names)
        assertHealthy(name);

      final Timer reopens = registry.find(IdleDatabaseClose.REOPEN_ON_APPLY_METER).timer();
      assertThat(reopens).as("the reopens of the apply thread are measured").isNotNull();
      assertThat(reopens.count()).isGreaterThan(databases);
      LogManager.instance().log(this, Level.INFO, "TEST: %d reopens on the apply threads, mean %.1f ms, max %.1f ms",
          reopens.count(), reopens.mean(TimeUnit.MILLISECONDS), reopens.max(TimeUnit.MILLISECONDS));
    } finally {
      Metrics.removeRegistry(registry);
      for (int i = 0; i < getServerCount(); i++)
        getServer(i).getConfiguration().setValue(GlobalConfiguration.SERVER_MAX_OPEN_DATABASES, 0);
      for (final String name : names)
        new ServerControlPlane(getServer(requireLeaderIndex())).dropDatabase(name);
      waitForAllServers();
    }
  }

  private void create(final int leader, final String name) {
    new ServerControlPlane(getServer(leader)).createDatabase(name);
    createType(name);
  }

  private void createType(final String databaseName) {
    getServer(requireLeaderIndex()).getDatabaseForOperator(databaseName).command("sql", "CREATE DOCUMENT TYPE " + TYPE);
  }

  /** Writes on the leader as a client does: a refusal of an instance being closed for reopen is retried on the reopened one. */
  private void write(final String databaseName, final int from, final int count) throws InterruptedException {
    final ArcadeDBServer server = getServer(requireLeaderIndex());
    for (int attempt = 0; ; attempt++)
      try {
        final Database database = server.getDatabaseForOperator(databaseName);
        database.transaction(() -> {
          for (int i = from; i < from + count; i++)
            database.newDocument(TYPE).set("idx", i).save();
        });
        return;
      } catch (final DatabaseIsReopeningException e) {
        if (attempt == 50)
          throw e;
        Thread.sleep(5);
      }
  }

  private long count(final int serverIndex, final String databaseName) {
    return getServer(serverIndex).getDatabaseForOperator(databaseName).query("sql", "SELECT count(@rid) AS n FROM " + TYPE).next()
        .<Number>getProperty("n").longValue();
  }

  private void idleTimeout(final int serverIndex, final long millis) {
    getServer(serverIndex).getConfiguration().setValue(GlobalConfiguration.SERVER_DATABASE_IDLE_TIMEOUT, millis);
  }

  private void closeOnEveryNode(final String databaseName) throws InterruptedException {
    for (int i = 0; i < getServerCount(); i++)
      assertThat(closeIdle(i, databaseName)).as("closed on server " + i).isTrue();
  }

  /** Several checks a little apart: work of the background between two of them delays the close instead of failing the test. */
  private boolean closeIdle(final int serverIndex, final String databaseName) throws InterruptedException {
    final ArcadeDBServer server = getServer(serverIndex);
    idleTimeout(serverIndex, 1);
    try {
      for (int attempt = 0; attempt < 20 && server.existsDatabase(databaseName); attempt++) {
        server.getDatabaseIdleCloser().check();
        Thread.sleep(20);
      }
    } finally {
      idleTimeout(serverIndex, 0);
    }
    return !server.existsDatabase(databaseName);
  }

  private void assertHealthy(final String databaseName) {
    for (int i = 0; i < getServerCount(); i++) {
      final ArcadeStateMachine stateMachine = getRaftPlugin(i).getRaftHAServer().getStateMachine();
      assertThat(stateMachine.isDatabaseDiverged(databaseName)).as("quarantined on server " + i).isFalse();
      assertThat(stateMachine.getCriticalHalt()).as("halt of server " + i).isNull();
      assertThat(stateMachine.applyRetry.heldEntryFloors).as("entries held on server " + i).isEmpty();
      assertThat(stateMachine.isResyncInProgress()).as("resync on server " + i).isFalse();
    }
  }

  private List<String> databasesReportedBy(final int serverIndex) throws Exception {
    return names(request(serverIndex, "GET", "/api/v1/cluster", null).getJSONArray("databases"));
  }

  private static List<String> names(final JSONArray databases) {
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < databases.length(); i++)
      names.add(databases.getJSONObject(i).getString("name"));
    return names;
  }

  private JSONObject post(final int serverIndex, final String path, final JSONObject body) throws Exception {
    return request(serverIndex, "POST", path, body);
  }

  private JSONObject request(final int serverIndex, final String method, final String path, final JSONObject body) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(serverIndex, path)).toURL().openConnection();
    connection.setRequestMethod(method);
    connection.setRequestProperty("Authorization", "Basic " + Base64.getEncoder()
        .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    try {
      if (body != null) {
        connection.setRequestProperty("Content-Type", "application/json");
        connection.setDoOutput(true);
        connection.getOutputStream().write(body.toString().getBytes(StandardCharsets.UTF_8));
      }
      assertThat(connection.getResponseCode()).as(path).isEqualTo(200);
      return new JSONObject(new String(connection.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      connection.disconnect();
    }
  }
}
