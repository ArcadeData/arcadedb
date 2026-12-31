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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.BootstrapFingerprint;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.PageManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.ha.raft.ArcadeStateMachine.BootstrapBaseline;
import com.arcadedb.server.ha.raft.BootstrapElection.PeerState;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for issue #15924: the fingerprint a node takes of its own open copy could be computed over files that
 * miss a committed page - its write had failed, so it waits for its retry outside the pending pages (issue #15918), or the
 * bounded wait for the flush had given up - and it was paired with the current transaction id as if it were settled. No
 * reader could tell: the election committed the pair as the cluster baseline, the verification of a baseline replaced a
 * copy that matched it, and the divergence check cleared its alert on two fingerprints that proved nothing.
 * <p>
 * One group of tests per reader of the pair. The failed write is the one {@code FailedFlushIsNotLeftOutOfACopyTest}
 * injects; the wait that gives up is a flush held with {@code PageManager.suspendFlushAndExecute}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class BootstrapUnsettledFingerprintTest {

  private static final String     DB_NAME    = "db-unsettled";
  private static final RaftPeerId LOCAL_PEER = RaftPeerId.valueOf("peer-0");

  @TempDir
  private Path            serverDir;
  private ArcadeDBServer  server;
  private LocalDatabase   localDb;
  private String          dbPath;
  private ExecutorService executor;
  private final AtomicBoolean diskBroken = new AtomicBoolean();

  @BeforeEach
  void setUp() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, serverDir.toString());
    // A reinstall, where one is expected, fails at once: there is no leader to download from
    config.setValue(GlobalConfiguration.HA_SNAPSHOT_INSTALL_RETRIES, 0);
    config.setValue(GlobalConfiguration.HA_SNAPSHOT_INSTALL_RETRY_BASE_MS, 0L);
    config.setValue(GlobalConfiguration.NETWORK_USE_SSL, false);
    server = new ArcadeDBServer(config);

    dbPath = serverDir.resolve(DB_NAME).toString();
    localDb = (LocalDatabase) new DatabaseFactory(dbPath).create();
    localDb.getSchema().createDocumentType("Seed");
    localDb.transaction(() -> localDb.newDocument("Seed").set("k", 0).save());
    assertThat(localDb.getPageManager().waitAllPagesOfDatabaseAreFlushed(localDb)).isTrue();
    server.registerDatabase(DB_NAME, localDb);
    executor = Executors.newSingleThreadExecutor();
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    PageManager.setPageWriteFaultInjector(null);
    executor.shutdownNow();
    executor.awaitTermination(30, TimeUnit.SECONDS);
    if (localDb != null && localDb.isOpen())
      localDb.drop();
  }

  // ------------------------------------------------------------------------------------------- the peer answer

  @Test
  void theAnswerToAPeerSaysTheFingerprintIsNotSettled() {
    commitAPageTheDiskRefuses();

    final JSONObject db = onlyDatabaseOf(PostBootstrapStateHandler.localDatabaseStates(fakeServer()));

    assertThat(db.getBoolean(BootstrapElection.STATE_SETTLED, true)).isFalse();
    assertThat(db.getString("fingerprint")).as("the two members an older peer reads keep their meaning").isEqualTo(rawFingerprint());
    assertThat(db.getLong("lastTxId")).isEqualTo(localDb.getLastTransactionId());
  }

  /** The common answer is the one a node that predates the member sends: nothing is added to it. */
  @Test
  void theAnswerOfASettledCopyIsTheOneAnOlderNodeSends() {
    final JSONObject db = onlyDatabaseOf(PostBootstrapStateHandler.localDatabaseStates(fakeServer()));

    assertThat(db.keySet()).containsExactlyInAnyOrder("name", "fingerprint", "lastTxId");
  }

  /** Mixed versions: the answer of a node that predates the member is parsed, and read as settled. */
  @Test
  void anAnswerWithoutTheMemberIsASettledOne() {
    final String older = """
        {"peerId":"peer-1","databases":[{"name":"alpha","fingerprint":"aaaa","lastTxId":12}]}""";
    final String unsettled = """
        {"peerId":"peer-1","databases":[{"name":"alpha","fingerprint":"aaaa","lastTxId":12,"settled":false}]}""";

    final BootstrapBaseline fromOlder = BootstrapElection.parseBootstrapState(older, null).get("alpha");
    assertThat(fromOlder.settled()).isTrue();
    assertThat(fromOlder.fingerprint()).isEqualTo("aaaa");
    assertThat(fromOlder.lastTxId()).isEqualTo(12L);
    assertThat(BootstrapElection.parseBootstrapState(unsettled, null).get("alpha").settled()).isFalse();

    final RaftPeerId peer = RaftPeerId.valueOf("peer-1");
    assertThat(BootstrapElection.probeOutcomeOf(peer, 200, older, Set.of("alpha")).states().get("alpha").settled()).isTrue();
    assertThat(BootstrapElection.probeOutcomeOf(peer, 200, unsettled, Set.of("alpha")).states().get("alpha").settled()).isFalse();
  }

  // ---------------------------------------------------------------------------------------------- the election

  @Test
  void theElectionSampleSaysItIsNotSettled() {
    commitAPageTheDiskRefuses();
    final BootstrapElection election = new BootstrapElection(FakeRaftHAServer.detached(), fakeServer());

    final PeerState local = election.computeLocalStates(LOCAL_PEER, Set.of(DB_NAME)).get(DB_NAME);

    assertThat(local.settled()).isFalse();
    assertThat(local.lastTxId()).as("the id counts the commit the files miss").isEqualTo(localDb.getLastTransactionId());
  }

  /** The pair of files that miss a page is not what the cluster starts from; the other databases are not held back. */
  @Test
  void theElectedSourceCommitsNoBaselineForACopyThatDoesNotSettle() {
    commitAPageTheDiskRefuses();
    final BootstrapElection election = new BootstrapElection(FakeRaftHAServer.detached(), fakeServer());
    election.resettleMaxWaitMs = 200L;
    final PeerState other = new PeerState(LOCAL_PEER, "other", "f".repeat(64), 7L);
    final Map<String, List<PeerState>> states = Map.of(
        DB_NAME, List.of(election.computeLocalStates(LOCAL_PEER, Set.of(DB_NAME)).get(DB_NAME)),
        "other", List.of(other));

    final Map<String, PeerState> toCommit = election.settledLocalStates(states, List.of(DB_NAME, "other"), LOCAL_PEER);

    assertThat(toCommit).containsOnlyKeys("other");
    assertThat(toCommit.get("other")).isSameAs(other);
  }

  /** A write the disk refused once is retried: the source waits for it and commits the pair of the complete files. */
  @Test
  void theElectedSourceCommitsTheSettledPairOnceTheDiskRecovers() {
    commitAPageTheDiskRefuses();
    final BootstrapElection election = new BootstrapElection(FakeRaftHAServer.detached(), fakeServer());
    final PeerState unsettled = election.computeLocalStates(LOCAL_PEER, Set.of(DB_NAME)).get(DB_NAME);
    assertThat(unsettled.settled()).isFalse();
    diskBroken.set(false);
    election.resettleMaxWaitMs = 60_000L;

    final PeerState committed = election.settledLocalStates(Map.of(DB_NAME, List.of(unsettled)), List.of(DB_NAME), LOCAL_PEER)
        .get(DB_NAME);

    assertThat(committed.settled()).isTrue();
    assertThat(committed.lastTxId()).isEqualTo(unsettled.lastTxId());
    assertThat(committed.fingerprint()).isNotEqualTo(unsettled.fingerprint()).isEqualTo(rawFingerprint());
  }

  // ------------------------------------------------------------------------- the verification of a baseline

  /** Same lastTxId, a fingerprint that differs: with a settled sample this is the mismatch that reinstalls the copy. */
  @Test
  void aCopyWhoseWriteFailedIsNotReplacedBecauseItsFingerprintDiffers() {
    final ArcadeStateMachine sm = newStateMachine();
    commitAPageTheDiskRefuses();

    sm.applyBootstrapFingerprintEntry(baseline("a".repeat(64), localDb.getLastTransactionId()), 50L);

    assertKeptAndLeftToTheDivergenceCheck(sm);
  }

  /** The other half: equal fingerprints prove no match either, the baseline's is the one of files this copy has moved past. */
  @Test
  void aCopyWhoseWriteFailedIsNotTakenForTheBaselineBecauseItsFingerprintIsEqual() {
    final ArcadeStateMachine sm = newStateMachine();
    commitAPageTheDiskRefuses();

    sm.applyBootstrapFingerprintEntry(baseline(rawFingerprint(), localDb.getLastTransactionId()), 50L);

    assertKeptAndLeftToTheDivergenceCheck(sm);
  }

  @Test
  void aCopyWhoseFlushDidNotDrainIsNotReplacedBecauseItsFingerprintDiffers() throws Exception {
    final ArcadeStateMachine sm = newStateMachine();

    final CountDownLatch committed = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final Future<?> hold = executor.submit(() -> {
      localDb.getPageManager().suspendFlushAndExecute(localDb, () -> {
        localDb.transaction(() -> localDb.newDocument("Seed").set("k", 1).save());
        committed.countDown();
        release.await(60, TimeUnit.SECONDS);
      });
      return null;
    });
    try {
      assertThat(committed.await(60, TimeUnit.SECONDS)).isTrue();

      sm.applyBootstrapFingerprintEntry(baseline("a".repeat(64), localDb.getLastTransactionId()), 50L);

      assertKeptAndLeftToTheDivergenceCheck(sm);
    } finally {
      release.countDown();
      hold.get(60, TimeUnit.SECONDS);
    }
  }

  /** A copy behind the baseline is behind whatever its fingerprint is: the lastTxId decides, as it did. */
  @Test
  void aCopyBehindTheBaselineIsStillReplaced() {
    final ArcadeStateMachine sm = newStateMachine();
    commitAPageTheDiskRefuses();

    sm.applyBootstrapFingerprintEntry(baseline("a".repeat(64), localDb.getLastTransactionId() + 1), 50L);

    assertThat(sm.bootstrapReplacementsPending).as("the reinstall was started, and is pending since no leader answers")
        .contains(DB_NAME);
    assertThat(sm.getBootstrapUnreconciledDatabases()).isEmpty();
  }

  /** The source's copy IS the baseline: nothing is verified, so nothing is left to verify later. */
  @Test
  void theSourceOfTheBaselineIsNotMarked() {
    final ArcadeStateMachine sm = newStateMachine();
    commitAPageTheDiskRefuses();

    sm.bootstrapInstalls.applyBootstrapFingerprintEntry(baseline("a".repeat(64), localDb.getLastTransactionId()), 50L, true);

    assertThat(sm.getBootstrapUnreconciledDatabases()).isEmpty();
    assertThat(sm.bootstrapReplacementsPending).isEmpty();
  }

  /** Control: without a failed write the same entry is the mismatch that reinstalls, so the tests above test the sample. */
  @Test
  void aSettledCopyWithADifferentFingerprintIsReplaced() {
    final ArcadeStateMachine sm = newStateMachine();

    sm.applyBootstrapFingerprintEntry(baseline("a".repeat(64), localDb.getLastTransactionId()), 50L);

    assertThat(sm.bootstrapReplacementsPending).contains(DB_NAME);
    assertThat(sm.getBootstrapUnreconciledDatabases()).isEmpty();
  }

  // ------------------------------------------------------------------------------------- the divergence check

  /** The leader reports the fingerprint of the files as this node's disk has them: without the page it could not write. */
  @Test
  void theDivergenceIsNotClearedOnTheFingerprintOfFilesThatMissAPage() {
    final ArcadeStateMachine sm = markedAsDiverged();
    commitAPageTheDiskRefuses();

    sm.reconcileBootstrapDivergence(Map.of(DB_NAME, new BootstrapBaseline(rawFingerprint(), 99L)));

    assertThat(sm.getBootstrapUnreconciledDatabases()).as("equal fingerprints, but the local one is not settled")
        .containsExactly(DB_NAME);

    // The next check, once the disk has taken the page, gives the verdict
    diskBroken.set(false);
    assertThat(BootstrapFingerprint.sample(localDb, 60_000L, true).settled()).isTrue();
    sm.reconcileBootstrapDivergence(Map.of(DB_NAME, new BootstrapBaseline(rawFingerprint(), 99L)));

    assertThat(sm.getBootstrapUnreconciledDatabases()).isEmpty();
  }

  @Test
  void theDivergenceIsNotClearedOnALeaderFingerprintThatIsNotSettled() {
    final ArcadeStateMachine sm = markedAsDiverged();

    sm.reconcileBootstrapDivergence(Map.of(DB_NAME, new BootstrapBaseline(rawFingerprint(), 99L, false)));

    assertThat(sm.getBootstrapUnreconciledDatabases()).containsExactly(DB_NAME);

    sm.reconcileBootstrapDivergence(Map.of(DB_NAME, new BootstrapBaseline(rawFingerprint(), 99L)));

    assertThat(sm.getBootstrapUnreconciledDatabases()).as("control: the same fingerprints, settled, clear it").isEmpty();
  }

  // ------------------------------------------------------------------------------------------------- fixtures

  private void assertKeptAndLeftToTheDivergenceCheck(final ArcadeStateMachine sm) {
    assertThat(sm.bootstrapReplacementsPending).as("no reinstall from the leader was started").isEmpty();
    assertThat(sm.needsSnapshotDownload).isFalse();
    assertThat(localDb.isOpen()).isTrue();
    assertThat(sm.getBootstrapUnreconciledDatabases()).as("the periodic check compares the copy with the leader's")
        .containsExactly(DB_NAME);
    assertThat(newStateMachine().getBootstrapUnreconciledDatabases()).as("and it survives the replay skip of a restart")
        .containsExactly(DB_NAME);
  }

  private ArcadeStateMachine newStateMachine() {
    final ArcadeStateMachine sm = new ArcadeStateMachine();
    sm.setServer(server);
    // The wait for the retry of a write the disk keeps refusing: the production bound would only make the tests slow
    sm.bootstrapInstalls.localSampleSettleMaxWaitMs = 200L;
    return sm;
  }

  /** A state machine that kept the local copy because it is fresher than the baseline, the mark the check re-verifies. */
  private ArcadeStateMachine markedAsDiverged() {
    final ArcadeStateMachine sm = newStateMachine();
    sm.applyBootstrapFingerprintEntry(baseline("f".repeat(64), localDb.getLastTransactionId() - 1), 50L);
    assertThat(sm.getBootstrapUnreconciledDatabases()).containsExactly(DB_NAME);
    return sm;
  }

  private static RaftLogEntryCodec.DecodedEntry baseline(final String fingerprint, final long lastTxId) {
    return RaftLogEntryCodec.decode(RaftLogEntryCodec.encodeBootstrapFingerprintEntry(DB_NAME, fingerprint, lastTxId));
  }

  /** The election and the peer answer walk the server's databases: the same stub as {@code BootstrapStateReadersInFlightPagesTest}. */
  private ArcadeDBServer fakeServer() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, serverDir.toString());
    config.setValue(GlobalConfiguration.NETWORK_USE_SSL, false);

    final FakeArcadeDBServer fake = FakeArcadeDBServer.create((String) null, config);
    fake.databaseNames(DB_NAME);
    fake.database(DB_NAME, new ServerDatabase(null, localDb));
    return fake;
  }

  private static JSONObject onlyDatabaseOf(final JSONArray dbs) {
    assertThat(dbs.length()).isEqualTo(1);
    assertThat(dbs.getJSONObject(0).getString("name")).isEqualTo(DB_NAME);
    return dbs.getJSONObject(0);
  }

  /** The fingerprint of the files as they stand on disk. */
  private String rawFingerprint() {
    return BootstrapFingerprint.compute(new File(dbPath));
  }

  private void commitAPageTheDiskRefuses() {
    diskBroken.set(true);
    PageManager.setPageWriteFaultInjector(id -> {
      if (diskBroken.get() && localDb.equals(id.getDatabase()))
        throw new IOException("simulated disk failure");
    });
    localDb.transaction(() -> localDb.newDocument("Seed").set("k", 1).save());
    localDb.getPageManager().waitAllPagesOfDatabaseAreFlushed(localDb);
    assertThat(localDb.getPageManager().hasFailedFlushOf(localDb)).as("the write of the page must have failed").isTrue();
  }
}
