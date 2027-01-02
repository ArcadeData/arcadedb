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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.schema.Schema;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.utility.FailPoints;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import com.arcadedb.exception.ConcurrentModificationException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14339, in a cluster: the indexes a {@code TRUNCATE TYPE} dropped come back when the truncate cannot create them again. Their
 * definitions are kept in the schema of every node by the save that drops them; the leader creates them again, through the
 * replicated schema, when it becomes ready and when a database opens on it.
 * <p>
 * The leader's death in the middle of the truncate is a crash image made with {@link FailPoints}: at the chosen batch the truncate
 * fails, and the index creations of the dying node are refused as a node that is going away refuses them (retryably, so nothing is
 * marked). The cluster then holds what a process death there leaves: the indexes dropped, their definitions kept, part of the records
 * deleted. The node is then stopped. Killing it in the middle of the statement is not possible in one JVM: the statement holds the
 * database read lock across its scan, which the close of the database waits for.
 */
// slow: a dozen cluster starts, minutes. The ha-raft shard of unit-tests excludes the tag and the "Slow Unit Tests of the other
// modules" step of mvn-test.yml selects it, ha-raft included, so the class still runs on every pull request
@Tag("slow")
class TruncateTypeCrashHATest extends BaseRaftHATest {
  private static final String TYPE    = "Truncated";
  private static final String UNIQUE  = TYPE + "[id]";
  private static final String BY_V    = TYPE + "[v]";
  private static final int    BATCH   = 10;
  private static final int    RECORDS = 6 * BATCH;

  /** The index builds the recovery threads of this JVM tried, counted at {@link FailPoints#SCHEMA_BEFORE_PENDING_INDEX_REBUILD}. */
  private final AtomicInteger recoveryAttempts = new AtomicInteger();

  private int             batchSizeBefore;
  private ExecutorService executor;
  /** The thread of a truncate being cut short: its index creations are refused as those of a node going away. */
  private volatile Thread dying;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected boolean persistentRaftStorage() {
    return true;
  }

  @Override
  protected int[] getServerToCheck() {
    return startedServers();
  }

  @BeforeEach
  void createTheType() {
    batchSizeBefore = GlobalConfiguration.TRUNCATE_BATCH_SIZE.getValueAsInteger();
    GlobalConfiguration.TRUNCATE_BATCH_SIZE.setValue(BATCH);
    executor = Executors.newSingleThreadExecutor();
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (Thread.currentThread() == dying)
        throw new NeedRetryException("TEST: the node is going away, the index is not created");
      if (PendingIndexRebuildRecovery.THREAD_NAME.equals(Thread.currentThread().getName()))
        recoveryAttempts.incrementAndGet();
    });

    final Database db = getServerDatabase(requireLeaderIndex(), getDatabaseName());
    db.command("sql", "CREATE DOCUMENT TYPE " + TYPE).close();
    db.command("sql", "CREATE PROPERTY " + TYPE + ".id INTEGER").close();
    db.command("sql", "CREATE PROPERTY " + TYPE + ".v INTEGER").close();
    db.command("sql", "CREATE INDEX ON " + TYPE + " (id) UNIQUE").close();
    db.command("sql", "CREATE INDEX ON " + TYPE + " (v) NOTUNIQUE").close();
    db.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        db.newDocument(TYPE).set("id", i).set("v", i % 7).save();
    });
    waitForAllServers();
  }

  @AfterEach
  void restore() throws InterruptedException {
    FailPoints.disarmAll();
    GlobalConfiguration.TRUNCATE_BATCH_SIZE.setValue(batchSizeBefore);
    executor.shutdownNow();
    executor.awaitTermination(1, TimeUnit.MINUTES);
  }

  /**
   * The leader dies at the third batch. The new leader creates the indexes again over the records left, on every node; the node that
   * died gets them when it comes back.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void aLeaderKilledDuringATruncateLeavesTheIndexesOnEveryNode() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;

    getServer(leader).stop();
    final int newLeader = awaitNewLeader(leader);
    awaitIndexesRebuiltOnStartedServers(left);

    restartServer(leader);
    assertThat(requireLeaderIndex()).as("the leadership stays with the survivors").isNotEqualTo(leader);
    awaitIndexesRebuiltOnStartedServers(left);
    assertDuplicateRefusedOn(newLeader);
    assertClusterConsistency();
  }

  /** Every node is stopped with the truncate cut short, and the whole cluster started again: the first leader creates the indexes. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aWholeClusterRestartedRebuilds() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    waitForAllServers();

    // the whole cluster goes down at the crash: no node starts its recovery while the others are being stopped. A node that takes
    // over meanwhile and is stopped mid-build is a different defect (a local schema change whose publish is refused), not this one
    for (int i = 0; i < getServerCount(); i++)
      recovery(i).disabledForTests = true;
    getServer(leader).stop();
    for (int i = 0; i < getServerCount(); i++)
      if (getServer(i).isStarted())
        getServer(i).stop();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(getServer(i).isStarted()).as("server %d stopped", i).isFalse();

    for (int i = 0; i < getServerCount(); i++)
      startServer(i);
    // a start builds a new Raft server, with a recovery of its own: the flag set above is gone with the instances stopped
    for (int i = 0; i < getServerCount(); i++)
      assertThat(recovery(i).disabledForTests).as("the recovery of server %d runs after the restart", i).isFalse();
    final int newLeader = requireLeaderIndex();
    assertThat(newLeader).as("a leader is elected after the restart").isGreaterThanOrEqualTo(0);
    awaitIndexesRebuiltOnStartedServers(left);
    assertDuplicateRefusedOn(newLeader);
    assertClusterConsistency();
  }

  /**
   * The database is closed on every survivor when the leader dies, so the leadership hook finds it nowhere. Opened on the new leader
   * later, it gets its indexes from the open.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aDatabaseOpenedAfterTheElectionIsRebuilt() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    waitForAllServers();

    for (int i = 0; i < getServerCount(); i++)
      if (i != leader)
        closeAndDeregister(i);
    getServer(leader).stop();
    final int newLeader = awaitNewLeader(leader);
    awaitTheRunOfItsLeadership(newLeader);
    assertThat(getServer(newLeader).getDatabaseNames()).as("nothing opened the database on the new leader")
        .doesNotContain(getDatabaseName());

    // the other survivor first, so the creations replicate to an open copy; it does not lead: it creates nothing at its open
    for (int i = 0; i < getServerCount(); i++)
      if (i != leader && i != newLeader)
        getServer(i).getDatabaseForOperator(getDatabaseName());
    getServer(newLeader).getDatabaseForOperator(getDatabaseName());

    awaitIndexesRebuiltOnStartedServers(left);
    restartServer(leader);
    awaitIndexesRebuiltOnStartedServers(left);
    assertClusterConsistency();
  }

  /**
   * A truncate holds its definitions while it runs: the leader's recovery, asked meanwhile, creates none of them, and the truncate
   * creates each once when it ends.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aRunningTruncateIsLeftAlone() throws Exception {
    final int leader = requireLeaderIndex();
    final CountDownLatch held = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicInteger batches = new AtomicInteger();
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_BATCH, point -> {
      if (batches.incrementAndGet() == 1) {
        held.countDown();
        awaitQuietly(release);
      }
    });

    final Future<?> truncate = executor.submit(() -> {
      getServerDatabase(leader, getDatabaseName()).command("sql", "TRUNCATE TYPE " + TYPE).close();
      return null;
    });
    try {
      assertThat(held.await(2, TimeUnit.MINUTES)).as("the truncate reaches its first batch").isTrue();
      final RaftHAServer raft = getRaftPlugin(leader).getRaftHAServer();
      recovery(leader).recoverAsNewLeader(raft);
      assertThat(recovery(leader).awaitQueuedRuns(1, TimeUnit.MINUTES)).as("the recovery ran").isTrue();

      final Schema schema = getServerDatabase(leader, getDatabaseName()).getSchema();
      assertThat(schema.existsIndex(UNIQUE)).as("no index is created while the truncate runs").isFalse();
      assertThat(schema.existsIndex(BY_V)).isFalse();
      assertThat(recoveryAttempts.get()).as("the recovery tried no build").isZero();
      assertThat(pendingNames(leader)).containsExactlyInAnyOrder(UNIQUE, BY_V);
    } finally {
      release.countDown();
    }
    truncate.get(2, TimeUnit.MINUTES);

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Database node = getServerDatabase(i, getDatabaseName());
      assertThat(node.countType(TYPE, false)).as("server %d", i).isZero();
      final List<String> indexNames = indexNamesOf(node);
      assertThat(indexNames).as("one index of each on server %d", i).containsExactlyInAnyOrder(UNIQUE, BY_V);
      assertThat(pendingNames(i)).as("server %d", i).isEmpty();
    }
    assertThat(recoveryAttempts.get()).isZero();
    assertClusterConsistency();
  }

  /**
   * Duplicates written while the indexes were dropped: the new leader's build of the UNIQUE index fails. The failure is marked on the
   * definition, replicated to every node, and the next leader does not try again.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aFailedDefinitionIsSeenOnEveryNodeAndNotRetried() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 1, true);
    final long left = RECORDS - BATCH + 1;

    // first leadership change: the leader dies
    getServer(leader).stop();
    final int newLeader = awaitNewLeader(leader);
    awaitTheRunOfItsLeadership(newLeader);
    Awaitility.await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(200))
        .until(() -> failureOf(newLeader) != null);
    assertThat(getServerDatabase(newLeader, getDatabaseName()).getSchema().existsIndex(BY_V)).as("the other index is built").isTrue();
    // at least one build of each index: an election that churns once can make it more, and is not what this test is about
    assertThat(recoveryAttempts.get()).as("each index was tried").isGreaterThanOrEqualTo(2);
    // from here nothing is left to build: the UNIQUE definition is marked failed, the other index is there
    final int attemptsOnceMarked = recoveryAttempts.get();

    // second leadership change: the other survivor leads, and does not try again
    final int other = firstSurvivorBut(leader, newLeader);
    raft(newLeader).transferLeadership(peerIdForIndex(other), 10_000);
    Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(50))
        .until(() -> !raft(newLeader).isLeader() && raft(other).isLeaderReady());
    awaitTheRunOfItsLeadership(other);
    assertThat(recoveryAttempts.get()).as("the second leader does not try the failed definition again").isEqualTo(attemptsOnceMarked);
    waitForAllServers();

    restartServer(leader);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Database node = getServerDatabase(i, getDatabaseName());
      assertThat(node.countType(TYPE, false)).as("server %d", i).isEqualTo(left);
      assertThat(node.getSchema().existsIndex(UNIQUE)).as("no UNIQUE index on server %d", i).isFalse();
      assertThat(failureOf(i)).as("the failure is seen on server %d", i).isNotNull().contains("Duplicated key");
      assertThat(node.getSchema().getIndexByName(BY_V).countEntries()).as("the other index is rebuilt on server %d", i)
          .isEqualTo(left);
    }
    assertThat(recoveryAttempts.get()).as("not tried again by any leader once marked").isEqualTo(attemptsOnceMarked);
    assertClusterConsistency();
  }

  /**
   * The truncate's own creation of its indexes is refused retryably while its node still leads: the end of its claim queues the
   * leader's run, which creates them. Before, nothing did until the next election or open, and the UNIQUE constraint was not enforced.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aTruncateWhoseOwnRebuildIsRefusedOnTheLeaderIsRebuiltWhenItEnds() throws Exception {
    final int leader = requireLeaderIndex();
    final Database db = getServerDatabase(leader, getDatabaseName());
    final Future<?> truncate = executor.submit(() -> {
      dying = Thread.currentThread();
      db.command("sql", "TRUNCATE TYPE " + TYPE).close();
      return null;
    });
    final Throwable failure = failureOf(truncate);
    dying = null;
    assertThat(failure).as("the truncate reports the indexes it could not create").isNotNull();
    assertThat(raft(leader).isLeader()).as("the node still leads").isTrue();

    awaitIndexesRebuiltOnStartedServers(0);
    assertClusterConsistency();
  }

  /**
   * A leader not READY within the quorum timeout (it applies a long backlog of the previous terms) keeps waiting while it leads in
   * the same term, and then creates the indexes. A wait interrupted while it still leads (its state machine closes) gives up with a
   * WARNING that names REBUILD INDEX.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aLeaderNotReadyWithinTheQuorumTimeoutKeepsWaitingWhileItLeads() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    final PendingIndexRebuildRecovery recovery = recovery(leader);
    final RaftHAServer raft = raft(leader);
    recovery.disabledForTests = false;

    final CapturingTestLogger logger = CapturingTestLogger.install();
    try {
      recovery.readinessWait = r -> {
        Thread.currentThread().interrupt();
        return false;
      };
      recovery.recoverAsNewLeader(raft);
      assertThat(recovery.awaitQueuedRuns(1, TimeUnit.MINUTES)).isTrue();
    } finally {
      logger.uninstall();
    }
    assertThat(logger.formattedAt(Level.WARNING)).as("the interrupted wait says what to run")
        .anyMatch(line -> line.contains("are not created again") && line.contains("REBUILD INDEX"));
    assertThat(pendingNames(leader)).as("nothing created by the run that gave up").hasSize(2);

    // readiness withheld for two quorum timeouts, then given
    final AtomicInteger waits = new AtomicInteger();
    recovery.readinessWait = r -> waits.incrementAndGet() > 2 && MaterializedViewRecovery.awaitLeaderReady(r);
    recovery.recoverAsNewLeader(raft);
    awaitIndexesRebuiltOnStartedServers(left);
    assertThat(waits.get()).as("the run waited again after each timeout").isGreaterThanOrEqualTo(3);
    assertClusterConsistency();
  }

  /**
   * A database closed and opened again while the run its first open asked for is still queued: the second open finds the run queued
   * and asks for none, so the queued run must build on the instance open now. It used to keep the closed one, found it closed and
   * built nothing, and the indexes waited for the next election, open or REBUILD INDEX.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aDatabaseReopenedWhileItsRunIsQueuedIsRebuiltOnTheInstanceOpenNow() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    waitForAllServers();

    final PendingIndexRebuildRecovery recovery = recovery(leader);
    final RaftHAServer raft = raft(leader);
    final CountDownLatch busy = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicInteger waits = new AtomicInteger();
    // the first run (the leadership's) holds the only thread of the recovery, then gives up: the open's run stays queued meanwhile
    recovery.readinessWait = r -> {
      if (waits.incrementAndGet() > 1)
        return MaterializedViewRecovery.awaitLeaderReady(r);
      busy.countDown();
      awaitQuietly(release);
      Thread.currentThread().interrupt();
      return false;
    };
    recovery.disabledForTests = false;
    try {
      recovery.recoverAsNewLeader(raft);
      assertThat(busy.await(1, TimeUnit.MINUTES)).as("the first run holds the recovery thread").isTrue();

      final DatabaseInternal first = embeddedOf(getServer(leader).getDatabaseForOperator(getDatabaseName()));
      recovery.recoverOpenedDatabase(getDatabaseName(), first);
      final long coalescedBefore = recovery.getCoalescedRequests();

      closeAndDeregister(leader);
      assertThat(first.isOpen()).isFalse();
      // the open asks for a run through the HA wrapper, and finds the first one queued
      final DatabaseInternal reopened = embeddedOf(getServer(leader).getDatabaseForOperator(getDatabaseName()));
      assertThat(reopened).isNotSameAs(first);
      assertThat(recovery.getCoalescedRequests()).as("the open's request joins the queued run").isEqualTo(coalescedBefore + 1);
    } finally {
      release.countDown();
    }

    assertThat(recovery.awaitQueuedRuns(1, TimeUnit.MINUTES)).isTrue();
    awaitIndexesRebuiltOnStartedServers(left);
    assertClusterConsistency();
  }

  /**
   * A truncate refused because another thread holds one of its indexes releases the ones it had claimed first. A run of the leader
   * meanwhile skipped those, so the refusal queues the run again: before, they waited for the next election, open or REBUILD INDEX.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aTruncateRefusedForAnIndexHeldElsewhereQueuesTheRunForTheOnesItReleased() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    waitForAllServers();
    final LocalSchema schema = (LocalSchema) getServerDatabase(leader, getDatabaseName()).getSchema().getEmbedded();

    final CountDownLatch held = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final Future<?> holder = executor.submit(() -> {
      try (final LocalSchema.TruncateClaim claim = schema.truncateRunning(List.of(BY_V))) {
        held.countDown();
        awaitQuietly(release);
      }
      return null;
    });
    try {
      assertThat(held.await(1, TimeUnit.MINUTES)).as("another thread holds " + BY_V).isTrue();
      recovery(leader).disabledForTests = false;
      final long runsBefore = recovery(leader).getRunsEnded();

      assertThatThrownBy(() -> schema.truncateRunning(List.of(UNIQUE, BY_V))).isInstanceOf(ConcurrentModificationException.class);

      Awaitility.await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(100))
          .until(() -> recovery(leader).getRunsEnded() > runsBefore);
      assertThat(recovery(leader).awaitQueuedRuns(1, TimeUnit.MINUTES)).isTrue();
      assertThat(pendingNames(leader)).as("the run created the index the refused truncate released, not the one held")
          .containsExactly(BY_V);
    } finally {
      release.countDown();
    }
    holder.get(1, TimeUnit.MINUTES);

    awaitIndexesRebuiltOnStartedServers(left);
    assertClusterConsistency();
  }

  /**
   * Issue #15797: the shutdown of the leader is requested while it creates the first of two indexes, and it still leads (no hand-off).
   * It ends the one it is creating and starts no other: the next leader does. Before, it went on, and an index whose entry the
   * cluster refused because the node was going away left the database quarantined, to be copied again in full.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aLeaderAskedToShutDownStartsNoOtherIndex() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    waitForAllServers();
    final RaftHAServer raft = raft(leader);
    final ArcadeStateMachine stateMachine = raft.getStateMachine();
    raft.configuration.setValue(GlobalConfiguration.HA_LEADER_HAND_OFF_ON_SHUTDOWN, false);

    final HeldBuild held = holdTheFirstBuildUntil(raft::isShutdownRequested);
    recovery(leader).disabledForTests = false;
    recovery(leader).recoverAsNewLeader(raft);
    assertThat(held.reached.await(1, TimeUnit.MINUTES)).as("the leader is creating the first index").isTrue();

    raft.prepareForShutdown();
    assertThat(recovery(leader).awaitQueuedRuns(1, TimeUnit.MINUTES)).as("the run ended").isTrue();

    assertThat(raft.isLeader()).as("it still leads: only the shutdown stopped it").isTrue();
    assertThat(held.builders).as("the index being created, and no other").hasSize(1);
    assertThat(pendingNames(leader)).as("the other definition is kept").hasSize(1);
    assertThat(stateMachine.isDatabaseDiverged(getDatabaseName())).isFalse();

    getServer(leader).stop();
    awaitNewLeader(leader);
    awaitIndexesRebuiltOnStartedServers(left);
    assertThat(stateMachine.isDatabaseDiverged(getDatabaseName())).as("the stopped node was not quarantined").isFalse();
    assertClusterConsistency();
  }

  /**
   * Issue #15797, a rolling restart: the leader is stopped while it creates an index. The hand-off waits the moment it takes, so the
   * index is published by the node that built it, and the node comes back with nothing to resync.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aLeaderStoppedWhileItCreatesAnIndexPublishesItBeforeTheHandOff() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    waitForAllServers();
    final RaftHAServer raft = raft(leader);
    final ArcadeStateMachine stateMachine = raft.getStateMachine();

    final HeldBuild held = holdTheFirstBuildUntil(raft::isShutdownRequested);
    recovery(leader).disabledForTests = false;
    recovery(leader).recoverAsNewLeader(raft);
    assertThat(held.reached.await(1, TimeUnit.MINUTES)).as("the leader is creating the first index").isTrue();

    getServer(leader).stop();
    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(stateMachine.isDatabaseDiverged(getDatabaseName())).as("the stopped node was not quarantined").isFalse();

    awaitNewLeader(leader);
    awaitIndexesRebuiltOnStartedServers(left);
    assertThat(held.builders).as("one index created by the stopped leader").containsOnlyOnce(held.builders.getFirst());
    assertThat(held.builders).as("and only the other one by the next").hasSize(2);

    restartServer(leader);
    assertThat(isDatabaseQuarantined(leader, getDatabaseName())).isFalse();
    awaitIndexesRebuiltOnStartedServers(left);
    assertClusterConsistency();
  }

  /** Issue #15797: a build longer than the grace does not hold the hand-off up, and is given up without a quarantine. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aBuildThatOutlastsTheGraceDoesNotHoldTheHandOffUp() throws Exception {
    final int leader = requireLeaderIndex();
    crashTheTruncateAt(leader, 3, false);
    final long left = RECORDS - 3 * BATCH;
    waitForAllServers();
    final RaftHAServer raft = raft(leader);
    final ArcadeStateMachine stateMachine = raft.getStateMachine();

    final HeldBuild held = holdTheFirstBuildUntil(() -> !raft.isLeader());
    recovery(leader).disabledForTests = false;
    recovery(leader).recoverAsNewLeader(raft);
    assertThat(held.reached.await(1, TimeUnit.MINUTES)).as("the leader is creating the first index").isTrue();

    getServer(leader).stop();
    assertThat(raft.getShutdownHandOff()).isEqualTo(RaftHAServer.ShutdownHandOff.HANDED_OFF);
    assertThat(stateMachine.isDatabaseDiverged(getDatabaseName())).as("the stopped node was not quarantined").isFalse();

    awaitNewLeader(leader);
    awaitIndexesRebuiltOnStartedServers(left);
    restartServer(leader);
    awaitIndexesRebuiltOnStartedServers(left);
    assertClusterConsistency();
  }

  /** The first build of a recovery thread, held at its start, and the thread of every build tried since, that one first. */
  private static final class HeldBuild {
    private final CountDownLatch reached  = new CountDownLatch(1);
    private final List<Thread>   builders = new CopyOnWriteArrayList<>();
  }

  private static HeldBuild holdTheFirstBuildUntil(final BooleanSupplier released) {
    final HeldBuild held = new HeldBuild();
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (!PendingIndexRebuildRecovery.THREAD_NAME.equals(Thread.currentThread().getName()))
        return;
      held.builders.add(Thread.currentThread());
      if (held.builders.size() > 1)
        return;
      held.reached.countDown();
      Awaitility.await().atMost(Duration.ofMinutes(1)).pollInSameThread().pollInterval(Duration.ofMillis(20))
          .until(released::getAsBoolean);
      // Longer than a hand-off that does not wait takes to start, far shorter than the grace of one that does
      Awaitility.await().pollInSameThread().pollDelay(Duration.ofMillis(200)).until(() -> true);
    });
    return held;
  }

  private static DatabaseInternal embeddedOf(final DatabaseInternal database) {
    DatabaseInternal local = database;
    while (local.getEmbedded() != local)
      local = local.getEmbedded();
    return local;
  }

  /**
   * Runs the truncate on {@code leader} and fails it right after batch {@code batch}: what a process death there leaves, see the class
   * javadoc. With {@code duplicate}, a record with the key of one left is written first, while the UNIQUE index is dropped.
   */
  private void crashTheTruncateAt(final int leader, final int batch, final boolean duplicate) throws Exception {
    final Database db = getServerDatabase(leader, getDatabaseName());
    final AtomicInteger batches = new AtomicInteger();
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_BATCH, point -> {
      if (batches.incrementAndGet() != batch)
        return;
      if (duplicate)
        db.transaction(() -> db.newDocument(TYPE).set("id", RECORDS - 1).set("v", 0).save());
      throw new IllegalStateException("TEST: the node dies after batch " + batch);
    });

    // a process death runs nothing after it: not the run the end of the truncate's claim queues on the leader, which creates the
    // indexes it left dropped (see aTruncateWhoseOwnRebuildIsRefusedOnTheLeaderIsRebuiltWhenItEnds)
    recovery(leader).disabledForTests = true;
    final Future<?> truncate = executor.submit(() -> {
      dying = Thread.currentThread();
      db.command("sql", "TRUNCATE TYPE " + TYPE).close();
      return null;
    });
    final Throwable failure = failureOf(truncate);
    assertThat(failure).as("the truncate is cut short").isNotNull();
    assertThat(batches.get()).isEqualTo(batch);
    FailPoints.disarm(FailPoints.TRUNCATE_AFTER_BATCH);
    dying = null;

    // the crash image, on every node: no index, both definitions kept and not failed
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Schema schema = getServerDatabase(i, getDatabaseName()).getSchema();
      assertThat(schema.existsIndex(UNIQUE)).as("server %d", i).isFalse();
      assertThat(schema.existsIndex(BY_V)).as("server %d", i).isFalse();
      assertThat(((LocalSchema) schema.getEmbedded()).getPendingIndexRebuilds()).as("server %d", i).hasSize(2)
          .allMatch(definition -> definition.failure() == null);
    }
  }

  private void awaitIndexesRebuiltOnStartedServers(final long records) {
    for (final int i : startedServers())
      Awaitility.await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
        final Database node = getServerDatabase(i, getDatabaseName());
        final Schema schema = node.getSchema();
        assertThat(pendingNames(i)).as("no definition left on server %d", i).isEmpty();
        assertThat(indexNamesOf(node)).as("one index of each on server %d", i).containsExactlyInAnyOrder(UNIQUE, BY_V);
        assertThat(schema.getIndexByName(UNIQUE).isUnique()).isTrue();
        assertThat(schema.getIndexByName(BY_V).isUnique()).isFalse();
        assertThat(node.countType(TYPE, false)).as("records left on server %d", i).isEqualTo(records);
        assertThat(schema.getIndexByName(UNIQUE).countEntries()).as("server %d", i).isEqualTo(records);
        assertThat(schema.getIndexByName(BY_V).countEntries()).as("server %d", i).isEqualTo(records);
      });
  }

  private void assertDuplicateRefusedOn(final int serverIndex) {
    final Database db = getServerDatabase(serverIndex, getDatabaseName());
    assertThatThrownBy(() -> db.transaction(() -> db.newDocument(TYPE).set("id", RECORDS - 1).set("v", 0).save()))
        .as("the UNIQUE index refuses a duplicate").isInstanceOf(DuplicatedKeyException.class);
  }

  private static List<String> indexNamesOf(final Database node) {
    return node.getSchema().getType(TYPE).getAllIndexes(false).stream().map(TypeIndex::getName).toList();
  }

  private List<String> pendingNames(final int serverIndex) {
    return ((LocalSchema) getServerDatabase(serverIndex, getDatabaseName()).getSchema().getEmbedded()).getPendingIndexRebuilds()
        .stream().map(PendingIndexRebuild::name).toList();
  }

  private String failureOf(final int serverIndex) {
    final PendingIndexRebuild definition = ((LocalSchema) getServerDatabase(serverIndex, getDatabaseName()).getSchema()
        .getEmbedded()).getPendingIndexRebuild(UNIQUE);
    return definition != null ? definition.failure() : null;
  }

  private int awaitNewLeader(final int formerLeader) {
    final int[] found = { -1 };
    Awaitility.await().atMost(Duration.ofMinutes(1)).pollInterval(Duration.ofMillis(100)).until(() -> {
      for (int i = 0; i < getServerCount(); i++)
        if (i != formerLeader && getServer(i).isStarted() && raft(i) != null && raft(i).isLeaderReady()) {
          found[0] = i;
          return true;
        }
      return false;
    });
    return found[0];
  }

  /** Waits for the run the leadership of {@code serverIndex} queued, in the term it leads in now, to have ended. */
  private void awaitTheRunOfItsLeadership(final int serverIndex) {
    final long term = raft(serverIndex).getCurrentTerm();
    Awaitility.await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(50))
        .until(() -> recovery(serverIndex).getLeaderRunEndedTerm() >= term);
  }

  private int firstSurvivorBut(final int stopped, final int excluded) {
    for (int i = 0; i < getServerCount(); i++)
      if (i != stopped && i != excluded)
        return i;
    throw new IllegalStateException("no third server");
  }

  /** As a database not loaded at startup is: not open and not registered, opened by the next request that names it. */
  private void closeAndDeregister(final int serverIndex) {
    final ArcadeDBServer server = getServer(serverIndex);
    final ServerDatabase database = server.getDatabaseForOperator(getDatabaseName());
    database.getEmbedded().close();
    server.removeDatabase(getDatabaseName());
  }

  private RaftHAServer raft(final int serverIndex) {
    final RaftHAPlugin plugin = getRaftPlugin(serverIndex);
    return plugin != null ? plugin.getRaftHAServer() : null;
  }

  private PendingIndexRebuildRecovery recovery(final int serverIndex) {
    return raft(serverIndex).getStateMachine().indexRecovery;
  }

  private static Throwable failureOf(final Future<?> future) throws InterruptedException {
    try {
      future.get(2, TimeUnit.MINUTES);
      return null;
    } catch (final ExecutionException e) {
      LogManager.instance().log(TruncateTypeCrashHATest.class, Level.INFO, "TEST: the truncate failed as planned: %s", e.getCause());
      return e.getCause();
    } catch (final TimeoutException e) {
      throw new AssertionError("the truncate did not end", e);
    }
  }

  private static void awaitQuietly(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
