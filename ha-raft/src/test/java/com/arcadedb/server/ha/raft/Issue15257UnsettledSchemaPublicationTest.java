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

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15257: a schema session on the leader whose publishing entry timed out once dispatched is not quarantined, since the entry
 * may still commit, and its change stays in the leader's schema. A DDL statement that started after that session ended used to be
 * judged against the change as if the cluster held it: {@code CREATE ... IF NOT EXISTS} found it, opened no session and was
 * answered success, an acknowledgement for a change the log may never hold. Until the log tells what became of the entry, such a
 * statement now waits for the outcome, bounded by the quorum timeout, and is refused as retryable when it is still unknown. A
 * committed entry lets everything be answered as usual; one the log truncated quarantines the database, as a refused one does.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15257UnsettledSchemaPublicationTest {
  private static final String DB            = "issue15257";
  private static final long   TERM          = 7L;
  private static final String TIMED_OUT     = "The entry was dispatched and its quorum did not answer in time";
  private static final String UNSETTLED     = "still being published";
  private static final String QUARANTINED   = "the cluster refused to publish";
  private static final String CREATE        = "CREATE PROPERTY Doc.f STRING";
  private static final String CREATE_RETRY  = "CREATE PROPERTY Doc.f IF NOT EXISTS STRING";
  /** Short enough that a statement refused for an unknown outcome does not slow the test, long enough to be a wait. */
  private static final long   SHORT_QUORUM  = 300L;
  /** A hang detector for a settlement that runs on a thread of its own, not a latency bound. */
  private static final long   SETTLE_WAIT_S = 60L;

  @TempDir
  Path tempDir;

  private LocalDatabase      db;
  private ArcadeStateMachine stateMachine;

  @BeforeEach
  void setUp() {
    db = (LocalDatabase) new DatabaseFactory(tempDir.resolve(DB).toString()).create();
    stateMachine = stateMachineOver(db);
    db.getSchema().createDocumentType("Doc");
    // A client's request: the node's own calls are never refused
    ProtocolContext.set("http");
  }

  @AfterEach
  void tearDown() {
    ProtocolContext.clear();
    if (db != null && db.isOpen()) {
      DatabaseContext.INSTANCE.getContext(db.getDatabasePath()).setCurrentUser(null);
      db.drop();
    }
  }

  /** The reported order: the retry with IF NOT EXISTS starts after the session ended, and must not be acknowledged. */
  @Test
  void aDdlThatStartsAfterTheSessionTimedOutIsRefusedWhileTheOutcomeIsUnknown() {
    final RaftReplicatedDatabase replicated = replicated(leader(timingOutOnce(new AtomicReference<>())).quorumTimeout(SHORT_QUORUM));

    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(ReplicationDispatchedTimeoutException.class)
        .hasMessageContaining(TIMED_OUT);
    assertThat(db.getSchema().getType("Doc").existsProperty("f")).as("the change is in this node's schema").isTrue();
    assertThat(stateMachine.isDatabaseDiverged(DB)).as("the entry may still commit: no quarantine").isFalse();
    assertThat(replicated.schemaSessionsInFlight()).as("the session itself has ended").isZero();
    assertThat(replicated.unsettledSchemaPublications()).isEqualTo(1);

    assertThatThrownBy(() -> replicated.command("sql", CREATE_RETRY)).as("not answered from a change whose fate is unknown")
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(UNSETTLED);
    assertThatThrownBy(() -> replicated.command("sql", "DROP PROPERTY Doc.nothing IF EXISTS")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(UNSETTLED);

    // Reads and record writes are not schema statements, and are answered as before
    replicated.query("sql", "SELECT FROM Doc").close();
    assertThat(replicated.unsettledSchemaPublications()).isEqualTo(1);
  }

  /** The log commits the entry after the wait gave up: from then on a schema statement is answered as usual. */
  @Test
  @Timeout(120)
  void aDdlIsAnsweredOnceTheLogCommitsTheEntry() throws Exception {
    final AtomicReference<Object[]> published = new AtomicReference<>();
    final RaftReplicatedDatabase replicated = replicated(leader(timingOutOnce(published)).quorumTimeout(SHORT_QUORUM));
    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(ReplicationDispatchedTimeoutException.class);

    applyOwnSchemaEntry(published.get(), TERM, 100L);
    awaitSettled(replicated);

    replicated.command("sql", CREATE_RETRY).close();
    assertThat(stateMachine.isDatabaseDiverged(DB)).as("the change is the one the cluster holds").isFalse();
    assertThat(stateMachine.lowestUnpersistedPublication()).as("the publication is forgotten").isEqualTo(Long.MAX_VALUE);
  }

  /** The apply raced the timeout: the publication is already settled when the session leaves it, and settles at once. */
  @Test
  @Timeout(120)
  void anEntryAppliedBeforeTheWaitGaveUpSettlesAtOnce() throws Exception {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      applyOwnSchemaEntry(args, TERM, 100L);
      throw new ReplicationDispatchedTimeoutException(TIMED_OUT);
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(SHORT_QUORUM));
    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(ReplicationDispatchedTimeoutException.class);

    awaitSettled(replicated);
    replicated.command("sql", CREATE_RETRY).close();
    assertThat(stateMachine.isDatabaseDiverged(DB)).isFalse();
  }

  /** A statement that arrives while the outcome is pending waits for it, and is answered as soon as the entry commits. */
  @Test
  @Timeout(120)
  void aDdlWaitingForTheOutcomeIsAnsweredWhenTheEntryCommits() throws Exception {
    final AtomicReference<Object[]> published = new AtomicReference<>();
    final RaftReplicatedDatabase replicated = replicated(leader(timingOutOnce(published)).quorumTimeout(60_000L));
    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(ReplicationDispatchedTimeoutException.class);

    final ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      final AtomicReference<Thread> waiter = new AtomicReference<>();
      final Future<?> retry = pool.submit(() -> {
        waiter.set(Thread.currentThread());
        return runAsAClient(replicated, CREATE_RETRY);
      });
      awaitWaiting(waiter);
      // Not a latency bound: a stall can only make this more true
      assertThatThrownBy(() -> retry.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);

      applyOwnSchemaEntry(published.get(), TERM, 100L);
      retry.get(SETTLE_WAIT_S, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }
    assertThat(stateMachine.isDatabaseDiverged(DB)).isFalse();
    assertThat(replicated.unsettledSchemaPublications()).isZero();
  }

  /**
   * A leadership change truncated the entry (this node applies an entry of a later term first): the change is in this node's
   * schema only, so the database is quarantined, and a schema statement is refused until the resync replaced the copy.
   */
  @Test
  @Timeout(120)
  void anEntryTruncatedByALeadershipChangeQuarantinesTheDatabase() throws Exception {
    final FakeRaftHAServer raft = leader(timingOutOnce(new AtomicReference<>())).quorumTimeout(SHORT_QUORUM);
    final RaftReplicatedDatabase replicated = replicated(raft);
    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(ReplicationDispatchedTimeoutException.class);
    assertThat(stateMachine.isDatabaseDiverged(DB)).isFalse();

    stateMachine.notifyTermIndexUpdated(TERM + 1, 101L);
    awaitSettled(replicated);

    assertThat(stateMachine.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(raft.calls("handOffLeadershipToResync")).as("a leader cannot resync from itself, so it hands off").hasSize(1);
    assertThatThrownBy(() -> replicated.command("sql", CREATE_RETRY)).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(QUARANTINED);
  }

  /** A script is refused before it runs, so the statements ahead of its DDL are not run by a refused attempt. */
  @Test
  void aScriptCarryingDdlIsRefusedBeforeItRuns() {
    final RaftReplicatedDatabase replicated = replicated(leader(timingOutOnce(new AtomicReference<>())).quorumTimeout(SHORT_QUORUM));
    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(ReplicationDispatchedTimeoutException.class);

    assertThatThrownBy(
        () -> replicated.command("sqlscript", "BEGIN; INSERT INTO Doc SET marker = 'ran'; COMMIT; CREATE PROPERTY Doc.g STRING;"))
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(UNSETTLED);
    assertThat(db.countType("Doc", false)).as("nothing of the script ran").isZero();
    assertThat(db.getSchema().getType("Doc").existsProperty("g")).isFalse();
  }

  /**
   * An in-place restart of Ratis builds a new state machine, which never heard of the publication: nothing will settle it any
   * more, so the next schema statement abandons it, which quarantines the database instead of refusing every DDL for good.
   */
  @Test
  @Timeout(120)
  void aPublicationTheCurrentStateMachineNeverHeardOfIsAbandonedAndQuarantines() throws Exception {
    final FakeRaftHAServer raft = leader(timingOutOnce(new AtomicReference<>())).quorumTimeout(SHORT_QUORUM);
    final RaftReplicatedDatabase replicated = replicated(raft);
    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(ReplicationDispatchedTimeoutException.class);

    final ArcadeStateMachine restarted = stateMachineOver(db);
    restarted.setRaftHAServer(raft);
    raft.stateMachine(restarted);

    assertThatThrownBy(() -> replicated.command("sql", CREATE_RETRY)).isInstanceOf(NeedRetryException.class);
    awaitSettled(replicated);
    assertThat(restarted.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
  }

  /** A committed entry whose ALL-quorum watch failed is committed: nothing is left pending. */
  @Test
  void aCommittedEntryWhoseAllQuorumFailedLeavesNothingPending() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().fails("replicateSchema",
        new MajorityCommittedAllFailedException("ALL quorum not reached after MAJORITY commit", null, 100L));
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(SHORT_QUORUM));

    assertThatThrownBy(() -> replicated.command("sql", CREATE)).isInstanceOf(MajorityCommittedAllFailedException.class);
    assertThat(replicated.unsettledSchemaPublications()).isZero();
    replicated.command("sql", CREATE_RETRY).close();
  }

  /** A session that published leaves nothing behind either: the healthy path is unchanged. */
  @Test
  void aPublishedSessionLeavesNothingPending() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(SHORT_QUORUM));

    replicated.command("sql", CREATE).close();
    replicated.command("sql", CREATE_RETRY).close();
    assertThat(replicated.unsettledSchemaPublications()).isZero();
    assertThat(stateMachine.lowestUnpersistedPublication()).isEqualTo(Long.MAX_VALUE);
    assertThat(broker.calls("replicateSchema")).hasSize(1);
  }

  /** The unknown-outcome predicate the session keys on. */
  @Test
  void onlyADispatchedTimeoutLeavesTheOutcomeUnknown() {
    assertThat(RaftReplicatedDatabase.isUnknownPublishOutcome(new ReplicationDispatchedTimeoutException("dispatched"))).isTrue();
    assertThat(RaftReplicatedDatabase.isUnknownPublishOutcome(
        new RuntimeException("wrapped", new ReplicationDispatchedTimeoutException("dispatched")))).isTrue();
    assertThat(RaftReplicatedDatabase.isUnknownPublishOutcome(new MajorityCommittedAllFailedException("committed", null, 1L)))
        .isFalse();
    assertThat(RaftReplicatedDatabase.isUnknownPublishOutcome(new NeedRetryException("refused"))).isFalse();
  }

  // -----------------------------------------------------------------------------------------------------------

  /** Times out the first schema entry once dispatched, and keeps what it was handed for the apply that may follow. */
  private static FakeRaftTransactionBroker timingOutOnce(final AtomicReference<Object[]> published) {
    final AtomicBoolean fired = new AtomicBoolean();
    return new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      if (!fired.compareAndSet(false, true))
        return null;
      published.set(args);
      throw new ReplicationDispatchedTimeoutException(TIMED_OUT);
    });
  }

  /** Applies the schema entry the broker was handed, as this node's own (the apply skips it), at {@code index}. */
  @SuppressWarnings("unchecked")
  private void applyOwnSchemaEntry(final Object[] args, final long term, final long index) {
    assertThat(args).as("the schema entry was handed to the broker").isNotNull();
    final ByteString payload = RaftLogEntryCodec.encodeSchemaEntry(DB, (String) args[1], (Map<Integer, String>) args[2],
        (Map<Integer, String>) args[3], (List<byte[]>) args[4], (List<Map<Integer, Integer>>) args[5], List.of(), false,
        List.of(), (SchemaDelta.Payload) args[8], (Map<Integer, String>) args[9]);
    final LogEntryProto logEntry = LogEntryProto.newBuilder().setTerm(term).setIndex(index)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(payload).build()).build();
    // On the built context: the builder drops a context it is given together with a log entry
    final TransactionContext trx = TransactionContext.newBuilder().setStateMachine(stateMachine).setLogEntry(logEntry).build();
    trx.setStateMachineContext(Boolean.TRUE);
    assertThat(stateMachine.applyTransaction(trx).isCompletedExceptionally()).isFalse();
  }

  /** The settlement runs on a thread of its own once the log told the outcome. */
  private static void awaitSettled(final RaftReplicatedDatabase replicated) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SETTLE_WAIT_S);
    while (replicated.unsettledSchemaPublications() > 0) {
      assertThat(System.nanoTime() < deadline).as("the publication settled").isTrue();
      Thread.sleep(5);
    }
  }

  /** Until the thread is parked in a timed wait, which is where a statement waiting for the outcome is. */
  private static void awaitWaiting(final AtomicReference<Thread> thread) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (thread.get() == null || thread.get().getState() != Thread.State.TIMED_WAITING) {
      assertThat(System.nanoTime() < deadline).as("the statement reached its wait").isTrue();
      Thread.sleep(5);
    }
  }

  private static Object runAsAClient(final RaftReplicatedDatabase replicated, final String statement) {
    ProtocolContext.set("http");
    try {
      replicated.command("sql", statement).close();
      return null;
    } finally {
      ProtocolContext.clear();
    }
  }

  private static ArcadeStateMachine stateMachineOver(final LocalDatabase database) {
    return new ArcadeStateMachine() {
      @Override
      DatabaseInternal databaseFor(final String databaseName) {
        return database;
      }

      @Override
      ClientId localClientId() {
        return null;
      }

      @Override
      long currentRaftTerm() {
        return TERM;
      }
    };
  }

  private FakeRaftHAServer leader(final FakeRaftTransactionBroker broker) {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(TERM)
        .transactionBroker(broker);
    stateMachine.setRaftHAServer(raft);
    return raft;
  }

  private RaftReplicatedDatabase replicated(final FakeRaftHAServer raft) {
    return new RaftReplicatedDatabase(TestServerHelper.unstartedServer(), db, raft);
  }
}
