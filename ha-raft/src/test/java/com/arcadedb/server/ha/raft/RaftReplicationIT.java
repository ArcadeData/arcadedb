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

import com.arcadedb.Constants;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.Schema;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.StaticBaseServerTest;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.FileUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for the Ratis-based HA system. Starts 3 ArcadeDB servers with HA_ENABLED=true,
 * verifies leader election, creates a database, writes data on the leader, and verifies replication
 * to all nodes.
 */
@Tag("IntegrationTest")
class RaftReplicationIT {

  private static final int    SERVER_COUNT  = 3;
  private static final String DATABASE_NAME = "raft-test-db";

  private ArcadeDBServer[] servers;
  /**
   * Raft ports in {@code [0, SERVER_COUNT)}, HTTP ports in {@code [SERVER_COUNT, 2 * SERVER_COUNT)}, drawn per test in
   * ONE call so the two families cannot coincide. A hand-picked Raft port that something else holds is answered by
   * Ratis with {@code System.exit(1)}, which takes the whole failsafe fork down (issue #8222).
   */
  private int[]            ports;

  @BeforeEach
  void setUp() throws Exception {
    GlobalConfiguration.TEST.setValue(true);
    GlobalConfiguration.SERVER_ROOT_PASSWORD.setValue("test1234");

    // Clean up any leftover databases and Ratis storage from previous runs
    for (int i = 0; i < SERVER_COUNT; i++)
      FileUtils.deleteRecursively(new File("./target/raft-databases" + i));
    FileUtils.deleteRecursively(new File("./target/ratis-storage"));

    // Create and pre-populate the database for each server
    for (int i = 0; i < SERVER_COUNT; i++) {
      final String dbPath = "./target/raft-databases" + i + "/" + DATABASE_NAME;
      if (i == 0) {
        // Create the database on the first server
        final DatabaseFactory factory = new DatabaseFactory(dbPath);
        try (final Database db = factory.create()) {
          db.transaction(() -> {
            final var type = db.getSchema().buildVertexType().withName("TestVertex").withTotalBuckets(3).create();
            type.createProperty("id", Long.class);
            type.createProperty("name", String.class);
            db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "TestVertex", "id");
          });
        }
      } else {
        // Copy the database to other server directories
        try {
          FileUtils.copyDirectory(new File("./target/raft-databases0/" + DATABASE_NAME), new File(dbPath));
        } catch (final IOException e) {
          throw new RuntimeException(e);
        }
      }
    }

    ports = StaticBaseServerTest.allocateFreePorts(2 * SERVER_COUNT);

    // Build the server address list
    final StringBuilder serverList = new StringBuilder();
    for (int i = 0; i < SERVER_COUNT; i++) {
      if (i > 0)
        serverList.append(",");
      serverList.append("localhost:").append(raftPort(i)).append(":").append(httpPort(i));
    }

    // Start all servers
    servers = new ArcadeDBServer[SERVER_COUNT];
    for (int i = 0; i < SERVER_COUNT; i++) {
      final ContextConfiguration config = new ContextConfiguration();
      config.setValue(GlobalConfiguration.SERVER_NAME, Constants.PRODUCT + "_raft_" + i);
      config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, "./target/raft-databases" + i);
      config.setValue(GlobalConfiguration.HA_ENABLED, true);
      config.setValue(GlobalConfiguration.HA_SERVER_LIST, serverList.toString());
      config.setValue(GlobalConfiguration.HA_RAFT_PORT, raftPort(i));
      config.setValue(GlobalConfiguration.HA_CLUSTER_NAME, "raft-test-cluster");
      config.setValue(GlobalConfiguration.SERVER_HTTP_INCOMING_HOST, "localhost");
      config.setValue(GlobalConfiguration.SERVER_HTTP_INCOMING_PORT, String.valueOf(httpPort(i)));
      config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, "./target");

      servers[i] = new ArcadeDBServer(config);
      servers[i].start();
    }

    // Wait for a Ratis leader to be elected
    waitForRatisLeader();
  }

  @AfterEach
  void tearDown() {
    if (servers != null)
      for (int i = servers.length - 1; i >= 0; i--)
        if (servers[i] != null)
          try {
            servers[i].stop();
          } catch (final Exception e) {
            // ignore
          }

    for (int i = 0; i < SERVER_COUNT; i++)
      FileUtils.deleteRecursively(new File("./target/raft-databases" + i));

    FileUtils.deleteRecursively(new File("./target/ratis-storage"));

    GlobalConfiguration.resetAll();

    TestServerHelper.checkActiveDatabases(true);
  }

  @Test
  void leaderElection() {
    // Verify exactly one Ratis leader exists
    int leaderCount = 0;
    for (final ArcadeDBServer server : servers)
      if (server.getHA() != null && server.getHA().isLeader())
        leaderCount++;

    assertThat(leaderCount).isEqualTo(1);
  }

  @Test
  void writeOnLeader() {
    // Find the leader server
    ArcadeDBServer leader = null;
    for (final ArcadeDBServer server : servers)
      if (server.getHA() != null && server.getHA().isLeader()) {
        leader = server;
        break;
      }

    assertThat(leader).isNotNull();

    // Write 10 vertices on the leader, one per transaction
    final Database leaderDb = leader.getDatabaseForOperator(DATABASE_NAME);
    for (int i = 0; i < 10; i++) {
      final int idx = i;
      leaderDb.transaction(() -> {
        final MutableVertex v = leaderDb.newVertex("TestVertex");
        v.set("id", (long) idx);
        v.set("name", "vertex-" + idx);
        v.save();
      });
    }

    // Verify the leader has 10 vertices
    final long leaderCount = leaderDb.query("sql", "SELECT count(*) as cnt FROM TestVertex")
        .nextIfAvailable().getProperty("cnt", 0L);
    assertThat(leaderCount).as("Leader should have 10 vertices").isEqualTo(10);

    // Wait for replication to followers and verify
    Awaitility.await()
        .atMost(10, TimeUnit.SECONDS)
        .pollInterval(500, TimeUnit.MILLISECONDS)
        .untilAsserted(() -> {
          for (final ArcadeDBServer server : servers) {
            final Database db = server.getDatabaseForOperator(DATABASE_NAME);
            final long count = db.query("sql", "SELECT count(*) as cnt FROM TestVertex")
                .nextIfAvailable().getProperty("cnt", 0L);
            assertThat(count)
                .as("Server %s should have 10 vertices", server.getServerName())
                .isEqualTo(10);
          }
        });
  }

  @Test
  void writeOnFollowerForwardsThroughRaft() {
    // Find a follower server (not the leader)
    ArcadeDBServer follower = null;
    for (final ArcadeDBServer server : servers)
      if (server.getHA() != null && !server.getHA().isLeader()) {
        follower = server;
        break;
      }

    assertThat(follower).isNotNull();

    // Writing on a follower via the local database API forwards the WAL through Raft.
    // The RaftClient transparently routes the write to the current leader.
    final Database followerDb = follower.getDatabaseForOperator(DATABASE_NAME);
    followerDb.transaction(() -> {
      final MutableVertex v = followerDb.newVertex("TestVertex");
      v.set("id", 100L);
      v.set("name", "follower-vertex");
      v.save();
    });
    // The write should succeed without throwing - Raft forwarding handles leader routing.
  }

  @Test
  void clusterStatus() {
    // Verify cluster status API
    for (final ArcadeDBServer server : servers) {
      final RaftHAServer raftHA = ((RaftHAPlugin) server.getHA()).getRaftHAServer();
      assertThat(raftHA).isNotNull();
      assertThat(raftHA.getClusterName()).isEqualTo("raft-test-cluster");
      assertThat(raftHA.getConfiguredServers()).isEqualTo(3);
      assertThat(raftHA.getLeaderName()).isNotNull();
    }

    // Verify exactly one leader
    long leaderCount = 0;
    for (final ArcadeDBServer server : servers)
      if (server.getHA().isLeader())
        leaderCount++;
    assertThat(leaderCount).isEqualTo(1);
  }

  /**
   * Regression test for issue #4075: the cluster configuration table on the leader was rendering
   * every peer as "Follower" because the role lookup compared the raw RaftPeerId to the leader's
   * display name (which has the HTTP address suffix).
   */
  @Test
  void clusterConfigurationTableShowsCorrectRoles() {
    ArcadeDBServer leader = null;
    for (final ArcadeDBServer server : servers)
      if (server.getHA() != null && server.getHA().isLeader()) {
        leader = server;
        break;
      }
    assertThat(leader).as("expected a Raft leader to be elected").isNotNull();

    final RaftHAServer raftHA = ((RaftHAPlugin) leader.getHA()).getRaftHAServer();
    final String table = raftHA.getClusterConfigurationTable();
    assertThat(table).as("cluster configuration table should be available on the leader").isNotNull();

    LogManager.instance().log(this, Level.INFO, "Cluster configuration table:\n%s", table);

    // Count how many data rows have role "Leader" vs "Follower". Data rows are formatted with
    // padded columns ("| Leader   |" / "| Follower |"); the header is "ROLE" and is excluded.
    long leaderRows = 0;
    long followerRows = 0;
    for (final String line : table.split("\n")) {
      if (!line.startsWith("|") || line.contains("ROLE"))
        continue;
      // Extract the role column (3rd pipe-delimited field).
      final String[] fields = line.split("\\|");
      if (fields.length < 4)
        continue;
      final String role = fields[3].trim();
      if ("Leader".equals(role))
        leaderRows++;
      else if ("Follower".equals(role))
        followerRows++;
    }

    assertThat(leaderRows).as("exactly one peer should be reported as Leader").isEqualTo(1L);
    assertThat(followerRows).as("the remaining peers should be reported as Followers")
        .isEqualTo(SERVER_COUNT - 1L);
  }

  @Test
  void peerReplicaAddresses() {
    // Verify replica addresses are populated
    for (final ArcadeDBServer server : servers) {
      final RaftHAServer raftHA = ((RaftHAPlugin) server.getHA()).getRaftHAServer();
      final String replicas = raftHA.getReplicaAddresses();
      assertThat(replicas).isNotEmpty();
    }
  }

  @Test
  void httpAddressesFallBackToLocalPortWhenNotConfigured() {
    // Reproduces a HA_SERVER_LIST that omits the HTTP port (host:raftPort only): the parsed
    // httpAddresses map is empty, which previously left leaderAddress null and replicaAddresses
    // empty and also broke DDL forwarding to the leader. The server must still report HTTP
    // endpoints by combining each peer's Raft host with this node's HTTP listening port.
    for (final ArcadeDBServer server : servers)
      ((RaftHAPlugin) server.getHA()).getRaftHAServer().getHttpAddresses().clear();

    for (final ArcadeDBServer server : servers) {
      final RaftHAServer raftHA = ((RaftHAPlugin) server.getHA()).getRaftHAServer();
      final int localHttpPort = server.getHttpServer().getPort();

      // Leader address is derived (host known from Raft, port from this node) instead of null.
      // Poll because a follower may briefly not yet know the leader right after election.
      Awaitility.await()
          .atMost(15, TimeUnit.SECONDS)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .until(() -> {
            final String addr = raftHA.getLeaderHttpAddress();
            return addr != null && addr.startsWith("localhost:");
          });

      // Replica addresses are no longer empty.
      assertThat(raftHA.getReplicaAddresses()).isNotEmpty();

      // For the local peer the derivation is exact: its own Raft host plus its own HTTP port.
      assertThat(raftHA.getPeerHttpAddress(raftHA.getLocalPeerId())).isEqualTo("localhost:" + localHttpPort);
    }
  }

  private int raftPort(final int index) {
    return ports[index];
  }

  private int httpPort(final int index) {
    return ports[SERVER_COUNT + index];
  }

  /**
   * Waits for exactly one leader AND for every server to know it. {@code isLeader()} turns true on the winner before the
   * followers hear its first heartbeat, and until then their {@code getLeaderName()} is null.
   */
  private void waitForRatisLeader() {
    Awaitility.await()
        .atMost(15, TimeUnit.SECONDS)
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .until(() -> {
          int leaders = 0;
          for (final ArcadeDBServer server : servers) {
            if (server.getHA() == null || server.getHA().getLeaderName() == null)
              return false;
            if (server.getHA().isLeader())
              leaders++;
          }
          return leaders == 1;
        });

    LogManager.instance().log(this, Level.INFO, "Ratis leader elected");
  }
}
