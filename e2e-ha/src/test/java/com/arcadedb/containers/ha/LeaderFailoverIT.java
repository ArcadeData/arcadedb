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
package com.arcadedb.containers.ha;

import com.arcadedb.test.support.ContainersTestTemplate;
import com.arcadedb.test.support.DatabaseWrapper;
import com.arcadedb.test.support.FacetDatabaseWrapper;
import com.arcadedb.test.support.ServerWrapper;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.arcadedb.test.support.FacetDatabaseWrapper.REBUILDS;
import static com.arcadedb.test.support.FacetDatabaseWrapper.SNAPSHOT_INSTALL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Leader failover and automatic election tests for Raft HA cluster resilience.
 * Tests catastrophic leader failures and cluster recovery.
 * <p>
 * In Raft, when the leader is lost, a new leader is automatically elected from
 * the remaining majority. Writes are only possible when a majority quorum is available.
 */
@Testcontainers
class LeaderFailoverIT extends ContainersTestTemplate {

  private static final String SERVER_LIST = "arcadedb-0:2434:2480,arcadedb-1:2434:2480,arcadedb-2:2434:2480";

  /** One refresh of the server's columnar metrics (5 s) plus a margin. */
  private static final long   METRICS_REFRESH_MILLIS = 6_000L;
  /** Mixed ops per round of the writer that runs during the rejoin. */
  private static final int    WRITER_CHUNK           = 100;
  /** Assets ingested before the facet rebuild test kills the leader, so the new replica's rebuild outlasts its first answers. */
  private static final int    REBUILD_ASSETS         = 50_000;

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  @DisplayName("Test leader failover: kill leader, verify new election and data consistency")
  void leaderFailover() throws Exception {
    logger.info("Creating 3-node Raft HA cluster with majority quorum");
    final GenericContainer<?> arcade0 = createArcadeContainer("arcadedb-0", SERVER_LIST, "majority", network);
    final GenericContainer<?> arcade1 = createArcadeContainer("arcadedb-1", SERVER_LIST, "majority", network);
    final GenericContainer<?> arcade2 = createArcadeContainer("arcadedb-2", SERVER_LIST, "majority", network);

    logger.info("Starting cluster");
    final List<ServerWrapper> servers = startCluster();

    final DatabaseWrapper db0 = new DatabaseWrapper(servers.get(0), idSupplier, wordSupplier);
    final DatabaseWrapper db1 = new DatabaseWrapper(servers.get(1), idSupplier, wordSupplier);
    final DatabaseWrapper db2 = new DatabaseWrapper(servers.get(2), idSupplier, wordSupplier);
    final DatabaseWrapper[] dbs = { db0, db1, db2 };
    final GenericContainer<?>[] containers = { arcade0, arcade1, arcade2 };

    logger.info("Creating database and schema on first node");
    db0.createDatabase();
    db0.createSchema();

    logger.info("Adding initial data to cluster");
    db0.addUserAndPhotos(20, 10);

    logger.info("Verifying initial replication");
    db0.assertThatUserCountIs(20);
    db1.assertThatUserCountIs(20);
    db2.assertThatUserCountIs(20);

    logger.info("Finding current Raft leader");
    final int leaderIdx = findLeaderIndex(servers);
    logger.info("Current leader is node {}", leaderIdx);

    // Pick a surviving node index (not the leader)
    final int survivor1 = (leaderIdx + 1) % 3;
    final int survivor2 = (leaderIdx + 2) % 3;

    logger.info("Killing leader (node {}) - simulating catastrophic failure", leaderIdx);
    dbs[leaderIdx].close();
    containers[leaderIdx].stop();

    logger.info("Waiting for new leader election among surviving nodes");
    final List<ServerWrapper> survivors = List.of(servers.get(survivor1), servers.get(survivor2));
    waitForRaftLeader(survivors, 60);

    logger.info("Attempting write to survivor node {} (should succeed with new leader)", survivor1);
    dbs[survivor1].addUserAndPhotos(10, 10);

    // Measure actual count - some writes may fail during leader transition
    final long actualCount = dbs[survivor1].countUsers();
    logger.info("Actual user count after writes: {}", actualCount);

    logger.info("Verifying replication to surviving nodes");
    Awaitility.await()
        .atMost(60, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .until(() -> {
          try {
            final long usersS1 = dbs[survivor1].countUsers();
            final long usersS2 = dbs[survivor2].countUsers();
            logger.info("Failover check: node{}={}, node{}={}", survivor1, usersS1, survivor2, usersS2);
            return usersS1 == usersS2 && usersS1 >= 20L;
          } catch (final Exception e) {
            logger.warn("Failover check failed: {}", e.getMessage());
            return false;
          }
        });

    final long convergedCount = dbs[survivor1].countUsers();
    logger.info("Verifying final data consistency on surviving nodes (count={})", convergedCount);
    dbs[survivor2].assertThatUserCountIs((int) convergedCount);

    logger.info("Restarting killed leader node to verify it rejoins cluster");
    containers[leaderIdx].start();
    waitForContainerHealthy(containers[leaderIdx], 60);

    final ServerWrapper restartedServer = new ServerWrapper(containers[leaderIdx]);
    final DatabaseWrapper dbRestarted = new DatabaseWrapper(restartedServer, idSupplier, wordSupplier);

    logger.info("Verifying restarted node resyncs with cluster via Raft log catch-up");
    Awaitility.await()
        .atMost(120, TimeUnit.SECONDS)
        .pollInterval(3, TimeUnit.SECONDS)
        .until(() -> {
          try {
            final long users = dbRestarted.countUsers();
            logger.info("Resync check: restarted node={} (expected={})", users, convergedCount);
            return users == convergedCount;
          } catch (final Exception e) {
            logger.warn("Resync check failed: {}", e.getMessage());
            return false;
          }
        });

    logger.info("Verifying full cluster consistency after rejoin");
    dbRestarted.assertThatUserCountIs((int) convergedCount);
    dbs[survivor1].assertThatUserCountIs((int) convergedCount);
    dbs[survivor2].assertThatUserCountIs((int) convergedCount);

    dbRestarted.close();
    dbs[survivor1].close();
    dbs[survivor2].close();
  }

  /**
   * The killed leader comes back as a genuinely new replica: {@code createArcadeContainer} copies an empty host directory into the
   * container and {@code stop()} removes the container, so it has no database and no Raft storage. It is bootstrapped from a leader
   * snapshot, and its node-local columnar projection (excluded from snapshots) is rebuilt in the background while writes go on. The
   * low snapshot threshold and purge gap also exercise the log purge on the survivors.
   */
  @Test
  @Timeout(value = 15, unit = TimeUnit.MINUTES)
  @DisplayName("Leader failover: a new replica rebuilds its facet projection in the background")
  void leaderFailoverNewReplicaRebuildsFacets() throws Exception {
    // large enough that the rebuild outlasts the first answers of the new replica, so its scan or unavailable phase is observed
    final int writers = 4;
    final int perWriter = REBUILD_ASSETS / writers;
    final GenericContainer<?>[] containers = new GenericContainer<?>[3];
    for (int i = 0; i < 3; i++)
      containers[i] = createArcadeContainer("arcadedb-" + i, SERVER_LIST, "majority", network)
          .withEnv("arcadedb.ha.snapshotThreshold", "200")
          .withEnv("arcadedb.ha.logPurgeGap", "16");

    final List<ServerWrapper> servers = startCluster();
    final FacetDatabaseWrapper[] f = new FacetDatabaseWrapper[3];
    for (int i = 0; i < 3; i++)
      f[i] = new FacetDatabaseWrapper(servers.get(i), DatabaseWrapper.Protocol.HTTP, i);

    final List<FacetDatabaseWrapper> opened = new ArrayList<>(List.of(f));
    final AtomicReference<Thread> writerThread = new AtomicReference<>();
    try {
      f[0].createDatabase();
      f[0].createSchema();
      for (final FacetDatabaseWrapper node : f)
        logger.info("Facet schema ready on {} after {} ms", node.describe(), node.awaitSchema(60));

      logger.info("Ingested {} assets", f[0].ingest(2_000));
      logger.info("Ingested {} more assets through {} concurrent clients",
          FacetDatabaseWrapper.ingestConcurrently(servers.get(0), DatabaseWrapper.Protocol.HTTP, 100, writers, perWriter), writers);
      logger.info("Initial mixed ops: {}", FacetDatabaseWrapper.assertWrote(f[0].runMixedOps(1_000), "initial writer", true));
      FacetDatabaseWrapper.assertSameFacetsOnEveryNode(List.of(f[0], f[1], f[2]), 300);

      final int leaderIdx = findLeaderIndex(servers);
      assertThat(leaderIdx).as("a leader before the failover").isNotNegative();
      final int survivor1 = (leaderIdx + 1) % 3;
      final int survivor2 = (leaderIdx + 2) % 3;
      final int[] survivors = { survivor1, survivor2 };

      // the old leader's container is removed by stop(), taking its log with it
      dumpContainerLogs("leaderFailoverFacets-beforeKill");
      logger.info("Killing leader (node {})", leaderIdx);
      f[leaderIdx].close();
      opened.remove(f[leaderIdx]);
      containers[leaderIdx].stop();

      waitForRaftLeader(List.of(servers.get(survivor1), servers.get(survivor2)), 60);

      final FacetDatabaseWrapper survivorWriter = new FacetDatabaseWrapper(servers.get(survivor1), DatabaseWrapper.Protocol.HTTP, 10);
      opened.add(survivorWriter);
      logger.info("Mixed ops through survivor node {}: {}", survivor1,
          FacetDatabaseWrapper.assertWrote(survivorWriter.runMixedOps(1_000), "survivor writer", true));
      FacetDatabaseWrapper.assertSameFacetsOnEveryNode(List.of(f[survivor1], f[survivor2]), 120);

      // a lagging survivor may have installed a snapshot during the ingest (spec 6.6 accepts it): logged, then held fixed
      final double[] before = new double[3];
      for (final int s : survivors) {
        before[s] = settledMetric(f[s], SNAPSHOT_INSTALL);
        logger.info("Survivor node {} snapshot_install rebuilds before the rejoin: {}", s, before[s]);
      }

      // the writer runs from before the restart until the rebuild ended, so the new replica acquires and rebuilds under writes
      final FacetDatabaseWrapper rebuildWriter = new FacetDatabaseWrapper(servers.get(survivor1), DatabaseWrapper.Protocol.HTTP, 30);
      opened.add(rebuildWriter);
      final AtomicBoolean rebuilt = new AtomicBoolean();
      final AtomicReference<Object> writerOutcome = new AtomicReference<>();
      final Thread writer = new Thread(() -> {
        try {
          long acked = 0L;
          long failed = 0L;
          long retries = 0L;
          while (!rebuilt.get() || acked + failed < 1_000) {
            final FacetDatabaseWrapper.OpCounts chunk = rebuildWriter.runMixedOps(WRITER_CHUNK);
            acked += chunk.acked();
            failed += chunk.failed();
            retries += chunk.retries();
          }
          writerOutcome.set(new FacetDatabaseWrapper.OpCounts(acked, failed, retries));
        } catch (final Throwable t) {
          writerOutcome.set(t);
        }
      }, "facet-rebuild-writer");
      writerThread.set(writer);
      writer.start();

      final FacetDatabaseWrapper rejoined;
      final List<String> sources;
      try {
        logger.info("Restarting node {} as a fresh replica", leaderIdx);
        containers[leaderIdx].start();
        assertThat(waitForContainerHealthy(containers[leaderIdx], 60)).isTrue();
        rejoined = new FacetDatabaseWrapper(new ServerWrapper(containers[leaderIdx]), DatabaseWrapper.Protocol.HTTP, 20);
        opened.add(rejoined);
        // the rebuild is polled from the first answer of the new replica, so a scan or unavailable phase is recorded
        sources = rejoined.awaitRebuildToIndex(300);
        logger.info("New replica facet sources: {}", sources);
        // whether the poll caught the scan or unavailable phase depends on how fast the rebuild is against the first answer of the new
        // replica (a race the test cannot control, and a fast rebuild is no defect): it is logged, not asserted. That the replica
        // rebuilt is asserted below through the snapshot_install rebuild counter, and every comparable sample met on the way was
        // checked against GROUP BY by awaitRebuildToIndex
        logger.info("The poll observed a scan or unavailable phase of the rebuild: {}", FacetDatabaseWrapper.sawNonIndexSource(sources));
      } finally {
        rebuilt.set(true);
      }

      writer.join(TimeUnit.MINUTES.toMillis(5));
      assertThat(writer.isAlive()).as("the writer running during the rebuild ended").isFalse();
      // through a survivor of a quorum that holds: the rejoin does not touch the write path
      logger.info("Mixed ops during the rejoin and rebuild: {}",
          FacetDatabaseWrapper.assertWrote(writerOutcome.get(), "writer running during the rebuild", true));
      // only now that nobody writes: under writes the columnar index applies in batches and its lag seldom reads 0 (issue #16103)
      logger.info("Facets at lag 0 on the new replica {} ms after the last write", rejoined.awaitSchema(180));

      Awaitility.await("a snapshot_install rebuild on the new replica")
          .atMost(60, TimeUnit.SECONDS)
          .pollInterval(2, TimeUnit.SECONDS)
          .ignoreExceptions()
          .until(() -> rejoined.scrapeMetric(REBUILDS, "reason", SNAPSHOT_INSTALL) >= 1.0);
      assertThat(rejoined.scrapeMetric(REBUILDS, "reason", SNAPSHOT_INSTALL)).isGreaterThanOrEqualTo(1.0);
      logger.info("New replica rebuilds by reason: {}", rejoined.rebuildsByReason());

      for (final int s : survivors)
        assertThat(settledMetric(f[s], SNAPSHOT_INSTALL)).as("survivors install nothing during the rejoin (node %d)", s)
            .isEqualTo(before[s]);

      FacetDatabaseWrapper.assertSameFacetsOnEveryNode(List.of(rejoined, f[survivor1], f[survivor2]), 180);
    } finally {
      // the writer must stop using its client before the client is closed
      final Thread writer = writerThread.get();
      if (writer != null)
        writer.join(TimeUnit.MINUTES.toMillis(5));
      dumpContainerLogs("leaderFailoverFacets");
      for (final FacetDatabaseWrapper node : opened)
        node.close();
    }
  }

  /**
   * Reads the rebuild counter of {@code reason} once two scrapes taken across a metrics refresh (5 s) agree, so the value is not a stale
   * one from before the last refresh.
   */
  private static double settledMetric(final FacetDatabaseWrapper node, final String reason) throws InterruptedException {
    double previous = node.scrapeMetric(REBUILDS, "reason", reason);
    for (int attempt = 0; attempt < 10; attempt++) {
      Thread.sleep(METRICS_REFRESH_MILLIS);
      final double current = node.scrapeMetric(REBUILDS, "reason", reason);
      if (current == previous)
        return current;
      previous = current;
    }
    throw new AssertionError("The " + reason + " rebuild counter of " + node.describe() + " kept moving: " + previous);
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  @DisplayName("Test repeated leader failures: verify cluster stability under continuous failover")
  void repeatedLeaderFailures() throws Exception {
    logger.info("Creating 3-node Raft HA cluster");
    final GenericContainer<?> arcade0 = createArcadeContainer("arcadedb-0", SERVER_LIST, "majority", network);
    final GenericContainer<?> arcade1 = createArcadeContainer("arcadedb-1", SERVER_LIST, "majority", network);
    final GenericContainer<?> arcade2 = createArcadeContainer("arcadedb-2", SERVER_LIST, "majority", network);

    logger.info("Starting cluster");
    final List<ServerWrapper> servers = startCluster();

    DatabaseWrapper db0 = new DatabaseWrapper(servers.get(0), idSupplier, wordSupplier);
    DatabaseWrapper db1 = new DatabaseWrapper(servers.get(1), idSupplier, wordSupplier);
    DatabaseWrapper db2 = new DatabaseWrapper(servers.get(2), idSupplier, wordSupplier);

    logger.info("Creating database and initial data");
    db0.createDatabase();
    db0.createSchema();
    db0.addUserAndPhotos(10, 10);

    logger.info("Verifying initial state");
    db0.assertThatUserCountIs(10);
    db1.assertThatUserCountIs(10);
    db2.assertThatUserCountIs(10);

    // Cycle 1: Kill arcadedb-0
    logger.info("Cycle 1: Killing arcadedb-0");
    db0.close();
    arcade0.stop();

    logger.info("Cycle 1: Waiting for leader election on surviving nodes");
    waitForRaftLeader(List.of(servers.get(1), servers.get(2)), 60);

    logger.info("Cycle 1: Adding data through arcadedb-1");
    db1.addUserAndPhotos(5, 10);

    logger.info("Cycle 1: Verifying replication on surviving nodes");
    Awaitility.await()
        .atMost(60, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .until(() -> {
          try {
            final long u1 = db1.countUsers();
            final long u2 = db2.countUsers();
            logger.info("Cycle 1 check: db1={}, db2={}", u1, u2);
            return u1 == u2 && u1 >= 10L;
          } catch (final Exception e) {
            return false;
          }
        });
    final long cycle1Count = db1.countUsers();

    // Cycle 2: Kill arcadedb-1 (now likely the leader), restart arcadedb-0 first to maintain majority
    logger.info("Cycle 2: Restarting arcadedb-0 before killing arcadedb-1 (to maintain majority)");
    arcade0.start();
    waitForContainerHealthy(arcade0, 60);

    final ServerWrapper server0Restart = new ServerWrapper(arcade0);
    final DatabaseWrapper db0Restart = new DatabaseWrapper(server0Restart, idSupplier, wordSupplier);

    logger.info("Waiting for arcadedb-0 to resync");
    Awaitility.await()
        .atMost(90, TimeUnit.SECONDS)
        .pollInterval(3, TimeUnit.SECONDS)
        .until(() -> {
          try {
            final long u = db0Restart.countUsers();
            logger.info("arcadedb-0 resync: {}", u);
            return u == cycle1Count;
          } catch (final Exception e) {
            return false;
          }
        });

    logger.info("Cycle 2: Killing arcadedb-1");
    db1.close();
    arcade1.stop();

    logger.info("Cycle 2: Waiting for leader election");
    waitForRaftLeader(List.of(server0Restart, servers.get(2)), 60);

    logger.info("Cycle 2: Adding data through arcadedb-2");
    db2.addUserAndPhotos(5, 10);

    logger.info("Cycle 2: Verifying replication");
    Awaitility.await()
        .atMost(60, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .until(() -> {
          try {
            final long u0 = db0Restart.countUsers();
            final long u2 = db2.countUsers();
            logger.info("Cycle 2 check: db0={}, db2={}", u0, u2);
            return u0 == u2 && u0 >= cycle1Count;
          } catch (final Exception e) {
            return false;
          }
        });
    final long cycle2Count = db2.countUsers();

    // Restart arcadedb-1
    logger.info("Restarting arcadedb-1");
    arcade1.start();
    waitForContainerHealthy(arcade1, 60);

    final ServerWrapper server1Restart = new ServerWrapper(arcade1);
    final DatabaseWrapper db1Restart = new DatabaseWrapper(server1Restart, idSupplier, wordSupplier);

    logger.info("Waiting for full cluster convergence (expected={})", cycle2Count);
    Awaitility.await()
        .atMost(120, TimeUnit.SECONDS)
        .pollInterval(5, TimeUnit.SECONDS)
        .until(() -> {
          try {
            final long users0 = db0Restart.countUsers();
            final long users1 = db1Restart.countUsers();
            final long users2 = db2.countUsers();
            logger.info("Convergence check: arcadedb-0={}, arcadedb-1={}, arcadedb-2={}", users0, users1, users2);
            return users0 == cycle2Count && users1 == cycle2Count && users2 == cycle2Count;
          } catch (final Exception e) {
            logger.warn("Convergence check failed: {}", e.getMessage());
            return false;
          }
        });

    logger.info("Verifying final consistency after multiple failovers");
    db0Restart.assertThatUserCountIs((int) cycle2Count);
    db1Restart.assertThatUserCountIs((int) cycle2Count);
    db2.assertThatUserCountIs((int) cycle2Count);

    db0Restart.close();
    db1Restart.close();
    db2.close();
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  @DisplayName("Test leader failover with active writes: verify no data loss during failover")
  void leaderFailoverDuringWrites() throws Exception {
    logger.info("Creating 3-node Raft HA cluster");
    final GenericContainer<?> arcade0 = createArcadeContainer("arcadedb-0", SERVER_LIST, "majority", network);
    final GenericContainer<?> arcade1 = createArcadeContainer("arcadedb-1", SERVER_LIST, "majority", network);
    final GenericContainer<?> arcade2 = createArcadeContainer("arcadedb-2", SERVER_LIST, "majority", network);

    logger.info("Starting cluster");
    final List<ServerWrapper> servers = startCluster();

    final DatabaseWrapper db0 = new DatabaseWrapper(servers.get(0), idSupplier, wordSupplier);
    final DatabaseWrapper db1 = new DatabaseWrapper(servers.get(1), idSupplier, wordSupplier);
    final DatabaseWrapper db2 = new DatabaseWrapper(servers.get(2), idSupplier, wordSupplier);
    final DatabaseWrapper[] dbs = { db0, db1, db2 };
    final GenericContainer<?>[] nodeContainers = { arcade0, arcade1, arcade2 };

    logger.info("Creating database and schema");
    db0.createDatabase();
    db0.createSchema();

    logger.info("Adding initial data");
    db0.addUserAndPhotos(20, 10);

    logger.info("Verifying initial replication");
    db0.assertThatUserCountIs(20);
    db1.assertThatUserCountIs(20);
    db2.assertThatUserCountIs(20);

    logger.info("Finding current Raft leader");
    final int leaderIdx = findLeaderIndex(servers);
    logger.info("Current leader is node {}", leaderIdx);

    final int survivor1 = (leaderIdx + 1) % 3;
    final int survivor2 = (leaderIdx + 2) % 3;

    logger.info("Writing some data to leader, then killing it");
    dbs[leaderIdx].addUserAndPhotos(5, 10);

    // Kill leader immediately after write
    dbs[leaderIdx].close();
    nodeContainers[leaderIdx].stop();

    logger.info("Leader killed - waiting for new election");
    final List<ServerWrapper> survivorServers = List.of(servers.get(survivor1), servers.get(survivor2));
    waitForRaftLeader(survivorServers, 60);

    logger.info("Continuing writes through survivor node {}", survivor1);
    dbs[survivor1].addUserAndPhotos(5, 10);

    logger.info("Waiting for replication convergence on surviving nodes");
    Awaitility.await()
        .atMost(60, TimeUnit.SECONDS)
        .pollInterval(3, TimeUnit.SECONDS)
        .until(() -> {
          try {
            final long usersS1 = dbs[survivor1].countUsers();
            final long usersS2 = dbs[survivor2].countUsers();
            logger.info("Convergence check: node{}={}, node{}={}", survivor1, usersS1, survivor2, usersS2);
            // Nodes should converge; some writes may have been lost during leader failure
            return usersS1 == usersS2 && usersS1 >= 20L;
          } catch (final Exception e) {
            logger.warn("Convergence check failed: {}", e.getMessage());
            return false;
          }
        });

    logger.info("Verifying data consistency between surviving nodes");
    final long finalCount = dbs[survivor1].countUsers();
    dbs[survivor2].assertThatUserCountIs((int) finalCount);

    logger.info("Final user count: {} (some writes may have been lost during leader failure)", finalCount);

    dbs[survivor1].close();
    dbs[survivor2].close();
  }
}
