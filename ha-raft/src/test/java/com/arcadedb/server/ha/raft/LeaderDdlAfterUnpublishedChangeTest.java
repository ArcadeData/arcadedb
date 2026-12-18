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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.protocol.ClientId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A leader whose schema change could not be published keeps the change in its own schema until its resync discards it. A retry of
 * the same DDL with {@code IF NOT EXISTS} (or {@code IF EXISTS}) finds the unpublished change already there, runs no schema
 * session, and answers success: an acknowledged DDL that the resync then removes from the whole cluster.
 * <p>
 * The same holds for a statement that meets the change while its session is still publishing: the answer is given before the
 * session has failed, so only the end of that session can tell it from one the cluster will hold.
 */
class LeaderDdlAfterUnpublishedChangeTest {
  private static final String REFUSAL = "the cluster refused to publish";
  private static final String DDL      = "CREATE PROPERTY Doc.f IF NOT EXISTS STRING";

  @TempDir
  Path tempDir;

  private          LocalDatabase      db;
  private          ArcadeStateMachine stateMachine;
  /** Run as a session ends its exclusive window, after it released the recording session and before it settles. */
  private volatile Runnable           beforeEndLeaderExclusive;

  @BeforeEach
  void setUp() {
    db = (LocalDatabase) new DatabaseFactory(tempDir.resolve("unpublishedDdl").toString()).create();
    stateMachine = new ArcadeStateMachine() {
      @Override
      DatabaseInternal databaseFor(final String databaseName) {
        return db;
      }

      @Override
      ClientId localClientId() {
        return null;
      }

      @Override
      long currentRaftTerm() {
        return 7L;
      }

      @Override
      void endLeaderExclusive(final String databaseName) {
        final Runnable hook = beforeEndLeaderExclusive;
        if (hook != null)
          hook.run();
        super.endLeaderExclusive(databaseName);
      }
    };
    db.getSchema().createDocumentType("Doc");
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

  @Test
  void aRetryOfTheRefusedDdlIsRefusedNotAnsweredFromTheUnpublishedSchema() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));

    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class)
        .hasStackTraceContaining("stepping down");
    assertThat(stateMachine.quarantineCause(db.getName())).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(db.getSchema().getType("Doc").existsProperty("f")).as("the change is in this node's schema only").isTrue();
    final int attempts = broker.calls("replicateSchema").size();

    assertThatThrownBy(() -> replicated.command("sql", DDL)).as("the retry must not be acknowledged")
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.command("sql", "CREATE PROPERTY Doc.f STRING")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.command("sql", "DROP PROPERTY Doc.nothing IF EXISTS")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.command("sqlscript", "CREATE PROPERTY Doc.g IF NOT EXISTS STRING;"))
        .as("a script carrying a DDL statement is a DDL").isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);

    assertThat(db.getSchema().getType("Doc").existsProperty("g")).as("a refused statement is not run").isFalse();
    assertThat(broker.calls("replicateSchema")).as("nothing was published by the refused ones").hasSize(attempts);
  }

  @Test
  void theCommandWithNamedParametersIsRefusedToo() {
    final RaftReplicatedDatabase replicated = replicated(leader(refusingBroker()));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    assertThatThrownBy(() -> replicated.command("sql", DDL, Map.<String, Object>of())).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.command("sql", "CREATE PROPERTY Doc.g IF NOT EXISTS STRING", "ignored"))
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
  }

  @Test
  @SuppressWarnings("deprecation")
  void theScriptEntryPointsAreRefusedToo() {
    final RaftReplicatedDatabase replicated = replicated(leader(refusingBroker()));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    assertThatThrownBy(() -> replicated.execute("sql", "CREATE PROPERTY Doc.g IF NOT EXISTS STRING;")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.execute("sqlscript", "CREATE PROPERTY Doc.g IF NOT EXISTS STRING;", Map.<String, Object>of()))
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
    assertThat(db.getSchema().getType("Doc").existsProperty("g")).isFalse();
  }

  @Test
  void aReadIsStillServedWhileTheSchemaChangeIsUnpublished() {
    final RaftReplicatedDatabase replicated = replicated(leader(refusingBroker()));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    try (final ResultSet rs = replicated.query("sql", "SELECT FROM schema:types")) {
      assertThat(rs.hasNext()).isTrue();
    }
    try (final ResultSet rs = replicated.command("sql", "SELECT FROM schema:types")) {
      assertThat(rs.hasNext()).as("a read sent as a command is not a DDL").isTrue();
    }
  }

  /**
   * Issue #15256: the pages of a record written now are computed against a copy that holds the unpublished change (its files, its
   * dictionary entries, its page versions), which no other node holds. A follower drops the pages of a file it does not have and
   * meets a version gap on the others, and the resync then replaces this copy: the write would be acknowledged and lost. It is
   * refused at commit, retryable, and the record is not written here either.
   */
  @Test
  void aRecordWriteIsRefusedAtCommitWhileTheSchemaChangeIsUnpublished() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    // The way a request reaches the database: the statement runs inside the transaction the handler opens around it
    assertThatThrownBy(() -> replicated.transaction(() -> replicated.command("sql", "INSERT INTO Doc SET f = 'written'").close(), false, 0))
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);

    assertThat(stateMachine.quarantineCause(db.getName())).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(broker.calls("replicateTransaction")).as("nothing went to the log").isEmpty();
    assertThat(replicated.isTransactionActive()).as("the refused transaction was rolled back").isFalse();
    assertThat(countOf("Doc")).as("nor was it written here").isZero();
  }

  /** A transaction that writes nothing publishes nothing, and is served: every HTTP read runs inside one. */
  @Test
  void aReadInsideATransactionIsStillServedWhileTheSchemaChangeIsUnpublished() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    final AtomicBoolean read = new AtomicBoolean();
    replicated.transaction(() -> {
      try (final ResultSet rs = replicated.query("sql", "SELECT FROM schema:types")) {
        read.set(rs.hasNext());
      }
    });
    assertThat(read.get()).isTrue();
    assertThat(broker.calls("replicateTransaction")).isEmpty();
  }

  /**
   * Issue #15256, the Java schema API: {@code getOrCreateDocumentType} finds the type the cluster refused and opens no schema
   * session, so nothing refuses it before the commit. The record written into its buckets, which no other node holds, is refused
   * there.
   */
  @Test
  void aRecordWrittenIntoATypeTheClusterRefusedThroughTheJavaApiIsRefusedAtCommit() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    assertThatThrownBy(() -> replicated.getSchema().createDocumentType("Unpublished15256")).isInstanceOf(NeedRetryException.class)
        .hasStackTraceContaining("stepping down");
    assertThat(stateMachine.quarantineCause(db.getName())).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    final int schemaAttempts = broker.calls("replicateSchema").size();

    // Documented: a read of the schema answers from this node's copy, and the type is there
    assertThat(replicated.getSchema().getOrCreateDocumentType("Unpublished15256").getName()).isEqualTo("Unpublished15256");
    assertThat(broker.calls("replicateSchema")).as("it found the type and opened no session").hasSize(schemaAttempts);

    assertThatThrownBy(() -> replicated.transaction(() -> replicated.newDocument("Unpublished15256").set("v", 1).save(), false, 0))
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
    assertThat(broker.calls("replicateTransaction")).as("nothing went to the log").isEmpty();
    assertThat(countOf("Unpublished15256")).isZero();
  }

  /**
   * Issue #15256, a new type through the Java schema API: it opens a session of its own, whose entry carries this node's schema,
   * the change the cluster refused included, to followers that hold none of its files. Refused before it changes anything.
   */
  @Test
  void aNewTypeThroughTheJavaApiIsRefusedBeforeItChangesAnything() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);
    final int schemaAttempts = broker.calls("replicateSchema").size();

    assertThatThrownBy(() -> replicated.getSchema().createDocumentType("Other15256")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.getSchema().getOrCreateDocumentType("Other15256")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(REFUSAL);

    assertThat(db.getSchema().existsType("Other15256")).as("a refused session changes nothing").isFalse();
    assertThat(broker.calls("replicateSchema")).as("and publishes nothing").hasSize(schemaAttempts);
  }

  /**
   * Issue #15256: a session that waits for the recording session of another one, which then fails, is admitted before the
   * quarantine exists. It must not run once it holds the recording session: its entry would carry the failed change.
   */
  @Test
  @Timeout(120)
  void aSessionQueuedBehindOneThatFailsIsRefusedOnceItHoldsTheRecordingSession() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      throw new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down");
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).as("the first session reached the log").isTrue();

      final AtomicReference<Thread> queuedThread = new AtomicReference<>();
      final Future<?> queued = pool.submit(() -> {
        queuedThread.set(Thread.currentThread());
        return replicated.getSchema().createDocumentType("Queued15256");
      });
      awaitWaitingForTheRecordingSession(queuedThread);
      assertThat(stateMachine.quarantineCause(db.getName())).as("admitted before the first session failed").isNull();

      release.countDown();
      assertThatThrownBy(() -> first.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("stepping down");
      assertThatThrownBy(() -> queued.get(60, TimeUnit.SECONDS)).hasRootCauseInstanceOf(NeedRetryException.class)
          .hasStackTraceContaining(REFUSAL);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(broker.calls("replicateSchema")).as("only the first session reached the log").hasSize(1);
    assertThat(db.getSchema().existsType("Queued15256")).isFalse();
    assertThat(replicated.schemaSessionsInFlight()).isZero();
  }

  /** Until the thread is parked waiting for the recording session another session holds. */
  private static void awaitWaitingForTheRecordingSession(final AtomicReference<Thread> thread) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (true) {
      final Thread t = thread.get();
      if (t != null)
        for (final StackTraceElement frame : t.getStackTrace())
          if ("acquireRecordingSession".equals(frame.getMethodName()))
            return;
      assertThat(System.nanoTime() < deadline).as("the session reached its wait for the recording session").isTrue();
      Thread.sleep(5);
    }
  }

  /**
   * Issue #15256, openCypher: a {@code CREATE} of a label whose type exists only as the refused change is not a DDL to the analyzer
   * and creates no type, it writes into the type's buckets. Refused at commit. A label with no type at all opens a schema session,
   * refused before it changes anything.
   */
  @Test
  void anOpenCypherCreateOfAnUnpublishedLabelIsRefused() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    assertThatThrownBy(() -> replicated.getSchema().createVertexType("Person15256")).isInstanceOf(NeedRetryException.class);
    assertThat(stateMachine.quarantineCause(db.getName())).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);

    assertThatThrownBy(() -> replicated.command("opencypher", "CREATE (:Person15256 {name: 'refused'})").close())
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.command("opencypher", "MERGE (:Person15256 {name: 'refused'})").close())
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
    assertThatThrownBy(() -> replicated.command("opencypher", "CREATE (:Label15256 {name: 'refused'})").close())
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);

    assertThat(broker.calls("replicateTransaction")).as("nothing went to the log").isEmpty();
    assertThat(countOf("Person15256")).isZero();
    assertThat(db.getSchema().existsType("Label15256")).isFalse();
  }

  /**
   * The node's own writers (a server plugin, a scheduled job) read {@link ProtocolContext#INTERNAL}, and their pages are computed
   * against the same copy: refused alike.
   */
  @Test
  void theNodesOwnWriteIsRefusedToo() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    ProtocolContext.set(ProtocolContext.INTERNAL);
    assertThatThrownBy(() -> replicated.transaction(() -> replicated.newDocument("Doc").set("v", 1).save(), false, 0))
        .isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
    assertThat(broker.calls("replicateTransaction")).isEmpty();
  }

  /** Once the resync has replaced the copy and lifted the quarantine, writes are served again. */
  @Test
  void writesAreServedAgainOnceTheResyncLiftedTheQuarantine() {
    final FakeRaftTransactionBroker broker = refusingBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);
    assertThatThrownBy(() -> replicated.transaction(() -> replicated.newDocument("Doc").set("v", 1).save(), false, 0))
        .isInstanceOf(NeedRetryException.class);

    stateMachine.clearDivergedDatabase(db.getName());

    replicated.transaction(() -> replicated.newDocument("Doc").set("v", 2).save(), false, 0);
    replicated.transaction(() -> replicated.command("sql", "INSERT INTO Doc SET v = 3").close(), false, 0);
    assertThat(broker.calls("replicateTransaction")).as("both went to the log").hasSizeGreaterThanOrEqualTo(2);
  }

  private long countOf(final String typeName) {
    try (final ResultSet rs = db.query("sql", "SELECT count(*) AS c FROM " + typeName)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  @Test
  void theNodesOwnCallIsNotRefused() {
    final RaftReplicatedDatabase replicated = replicated(leader(refusingBroker()));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    ProtocolContext.set(ProtocolContext.INTERNAL);
    try (final ResultSet rs = replicated.command("sql", DDL)) {
      assertThat(rs.hasNext()).as("the engine's own call is judged as before").isTrue();
    }
  }

  @Test
  void aReplicaStillForwardsTheDdlInsteadOfJudgingIt() {
    final ContextConfiguration configuration = new ContextConfiguration();
    // No leader address is known to the fake: the forward gives up at once instead of waiting for one
    configuration.setValue(GlobalConfiguration.HA_FORWARD_LEADER_WAIT_TIMEOUT_MS, 50);
    final ArcadeDBServer server = TestServerHelper.unstartedServer("replica", configuration);
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(false).currentTerm(7L)
        .transactionBroker(new FakeRaftTransactionBroker());
    stateMachine.setRaftHAServer(raft);
    assertThat(stateMachine.quarantineUnpublishedSchemaChange(db.getName(), "schema change",
        new NeedRetryException("Refused a schema change on database 'Doc' proposed by another node"))).isTrue();
    final RaftReplicatedDatabase replicated = new RaftReplicatedDatabase(server, db, raft);
    // A client thread always carries the user its listener bound: one with none is refused before any forward (#15188)
    DatabaseContext.INSTANCE.getContext(db.getDatabasePath()).setCurrentUser(clientUser());

    assertThatThrownBy(() -> replicated.command("sql", DDL)).as("it went down the forward path, which had no leader to reach")
        .isInstanceOf(TransactionException.class).hasMessageContaining("Cannot forward command to leader");
  }

  @Test
  void aDdlOnALeaderWithNothingUnpublishedStaysIdempotent() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));

    replicated.command("sql", DDL).close();
    final int published = broker.calls("replicateSchema").size();
    replicated.command("sql", DDL).close();

    assertThat(db.getSchema().getType("Doc").existsProperty("f")).isTrue();
    assertThat(published).as("the first one published").isEqualTo(1);
    assertThat(broker.calls("replicateSchema")).as("the second one is a no-op").hasSize(published);
    assertThat(stateMachine.isDatabaseDiverged(db.getName())).isFalse();
    assertThat(replicated.schemaSessionsInFlight()).as("a session that published is over").isZero();
  }

  @Test
  void aSessionThatFailedIsOverAsFarAsTheDdlThatFollowsIsConcerned() {
    final RaftReplicatedDatabase replicated = replicated(leader(refusingBroker()));
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class);

    assertThat(replicated.schemaSessionsInFlight()).as("a count left behind would delay every later DDL").isZero();
  }

  /**
   * The answer of a statement that meets the change of a session still publishing is given before that session has failed, so the
   * quarantine is not there to be found when the statement returns: it must wait for the session, and then see it.
   */
  @Test
  @Timeout(120)
  void aDdlThatMeetsTheChangeOfASessionStillPublishingIsRefusedWhenThatSessionFails() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      throw new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down");
    });
    // Above anything the test waits, so a wait that ends by timing out cannot pass for one that ended with the session
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).as("the first session reached the log").isTrue();
      assertThat(replicated.schemaSessionsInFlight()).isEqualTo(1);
      assertThat(stateMachine.quarantineCause(db.getName())).as("it has not failed yet").isNull();

      final Future<?> second = pool.submit(() -> runAsAClient(replicated, DDL));
      // Not a latency bound: a stall can only make this more true
      assertThatThrownBy(() -> second.get(500, TimeUnit.MILLISECONDS)).as("it must not be answered from the change in flight")
          .isInstanceOf(TimeoutException.class);

      release.countDown();
      assertThatThrownBy(() -> first.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("stepping down");
      assertThatThrownBy(() -> second.get(60, TimeUnit.SECONDS)).as("the session it waited for failed").hasStackTraceContaining(REFUSAL);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(stateMachine.quarantineCause(db.getName())).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(replicated.schemaSessionsInFlight()).isZero();
  }

  /** The same statement, when the session it waited for publishes: it is answered, and nothing is refused that the cluster holds. */
  @Test
  @Timeout(120)
  void aDdlThatMeetsTheChangeOfASessionStillPublishingIsAnsweredWhenThatSessionPublishes() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      return null;
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).isTrue();

      final Future<?> second = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThatThrownBy(() -> second.get(500, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);

      release.countDown();
      first.get(60, TimeUnit.SECONDS);
      second.get(60, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(stateMachine.isDatabaseDiverged(db.getName())).isFalse();
    assertThat(replicated.schemaSessionsInFlight()).isZero();
  }

  /**
   * A wait that gives up while the session is still running establishes nothing about the change the statement found: a session can
   * take several quorum timeouts to learn what became of its entry, and to quarantine. The statement is refused, retryable, and it
   * is answered once the session has settled.
   */
  @Test
  @Timeout(120)
  void aDdlThatCannotWaitOutASessionStillPublishingIsRefusedNotAnswered() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      return null;
    });
    // Shorter than the session lasts, so the wait of the second statement ends with the session still running
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(300L));

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).isTrue();

      final Future<?> second = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThatThrownBy(() -> second.get(60, TimeUnit.SECONDS)).as("not answered while what became of the session is unknown")
          .hasStackTraceContaining("still being published").hasRootCauseInstanceOf(NeedRetryException.class);
      assertThat(first.isDone()).as("the session it could not wait out is still running").isFalse();

      release.countDown();
      first.get(60, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(stateMachine.isDatabaseDiverged(db.getName())).isFalse();
    assertThat(replicated.schemaSessionsInFlight()).isZero();
    replicated.command("sql", DDL).close();
  }

  /** The same wall when the session it could not wait out then fails: refused at once, and its retry refused on the quarantine. */
  @Test
  @Timeout(120)
  void aDdlThatCannotWaitOutASessionThatThenFailsIsRefusedAndSoIsItsRetry() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      throw new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down");
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(300L));

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).isTrue();

      final Future<?> second = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThatThrownBy(() -> second.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("still being published")
          .hasRootCauseInstanceOf(NeedRetryException.class);
      assertThat(first.isDone()).isFalse();

      release.countDown();
      assertThatThrownBy(() -> first.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("stepping down");
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(stateMachine.quarantineCause(db.getName())).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThatThrownBy(() -> replicated.command("sql", DDL)).isInstanceOf(NeedRetryException.class).hasMessageContaining(REFUSAL);
  }

  /** A wait that is interrupted establishes nothing either: the statement is refused, retryable, and not answered. */
  @Test
  @Timeout(120)
  void aDdlWhoseWaitIsInterruptedIsRefusedNotAnswered() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      return null;
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));

    final ExecutorService pool = Executors.newFixedThreadPool(1);
    final AtomicReference<Throwable> outcome = new AtomicReference<>();
    final AtomicReference<Thread> second = new AtomicReference<>();
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).isTrue();

      second.set(new Thread(() -> {
        try {
          runAsAClient(replicated, DDL);
        } catch (final Throwable t) {
          outcome.set(t);
        }
      }));
      second.get().start();
      awaitWaiting(second);
      second.get().interrupt();
      second.get().join(60_000L);

      assertThat(outcome.get()).as("not answered by an interrupted wait").isInstanceOf(NeedRetryException.class)
          .hasMessageContaining("still being published");

      release.countDown();
      first.get(60, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(replicated.schemaSessionsInFlight()).isZero();
  }

  /** A script with DDL that meets a session still publishing is refused before it runs, so the insert ahead of its DDL is not committed and replayed by the retry. */
  @Test
  @Timeout(120)
  void aScriptWithDdlThatCannotWaitOutASessionIsRefusedBeforeAnyStatementRuns() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      return null;
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(300L));

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).isTrue();

      final Future<?> script = pool.submit(() -> {
        ProtocolContext.set("http");
        try {
          replicated.command("sqlscript", "INSERT INTO Doc SET marker = 'ran'; CREATE PROPERTY Doc.other IF NOT EXISTS STRING;").close();
          return null;
        } finally {
          ProtocolContext.clear();
        }
      });
      assertThatThrownBy(() -> script.get(60, TimeUnit.SECONDS)).hasRootCauseInstanceOf(NeedRetryException.class);

      release.countDown();
      first.get(60, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    try (final ResultSet rs = db.query("sql", "SELECT count(*) AS c FROM Doc WHERE marker = 'ran'")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).as("no statement of the refused script ran").isZero();
    }
  }

  /**
   * The statement waits only for the sessions whose change it could have met, those whose callback had begun when it returned. A
   * session that starts afterwards cannot have put anything in front of it, so a stream of DDL from other clients does not keep it
   * waiting until the quorum timeout refuses it for nothing.
   */
  @Test
  @Timeout(120)
  void aDdlWaitsOnlyForTheSessionsThatHadBegunWhenItReturned() throws Exception {
    final CountDownLatch firstPublishing = new CountDownLatch(1);
    final CountDownLatch releaseFirst = new CountDownLatch(1);
    final CountDownLatch laterPublishing = new CountDownLatch(1);
    final CountDownLatch releaseLater = new CountDownLatch(1);
    final AtomicInteger sessions = new AtomicInteger();
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      if (sessions.incrementAndGet() == 1) {
        firstPublishing.countDown();
        awaitUninterruptibly(releaseFirst);
      } else {
        laterPublishing.countDown();
        awaitUninterruptibly(releaseLater);
      }
      return null;
    });
    // The statement below is a no-op: it opens no session of its own. Made before the wrapper exists, which would replicate it
    db.command("sql", "CREATE PROPERTY Doc.f STRING").close();
    // Above anything the test waits, so the statement cannot be released by its wait giving up
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));
    // The first session, done with the recording session, settles only once the later one is publishing: the two overlap, so
    // some session is in flight at every instant the statement could look
    final AtomicBoolean held = new AtomicBoolean();
    beforeEndLeaderExclusive = () -> {
      if (held.compareAndSet(false, true))
        awaitUninterruptibly(laterPublishing);
    };

    final ExecutorService pool = Executors.newFixedThreadPool(3);
    final AtomicReference<Thread> noOpThread = new AtomicReference<>();
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, "CREATE PROPERTY Doc.a STRING"));
      assertThat(firstPublishing.await(60, TimeUnit.SECONDS)).isTrue();
      // Queued behind the first session for the recording session, so it starts the moment the first one ends
      final Future<?> later = pool.submit(() -> runAsAClient(replicated, "CREATE PROPERTY Doc.c STRING"));

      final Future<?> noOp = pool.submit(() -> {
        noOpThread.set(Thread.currentThread());
        return runAsAClient(replicated, DDL);
      });
      awaitWaiting(noOpThread);
      assertThat(noOp.isDone()).as("it waits for the session it could have met").isFalse();

      releaseFirst.countDown();
      assertThat(laterPublishing.await(60, TimeUnit.SECONDS)).as("the later session is in flight now").isTrue();

      noOp.get(30, TimeUnit.SECONDS);
      assertThat(later.isDone()).as("answered while the later session is still publishing").isFalse();

      releaseLater.countDown();
      // The first statement returned after the later session had begun, so it waited for that one too
      first.get(60, TimeUnit.SECONDS);
      later.get(60, TimeUnit.SECONDS);
    } finally {
      releaseFirst.countDown();
      releaseLater.countDown();
      pool.shutdownNow();
    }
    assertThat(stateMachine.isDatabaseDiverged(db.getName())).isFalse();
    assertThat(replicated.schemaSessionsInFlight()).isZero();
  }

  /**
   * A session whose entry timed out once dispatched earns no quarantine, since the entry may still commit. A statement that met its
   * change must not be answered on the strength of the missing quarantine: what became of the change is not known.
   */
  @Test
  @Timeout(120)
  void aDdlThatMeetsTheChangeOfASessionWhoseEntryTimedOutIsRefusedNotAnswered() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      throw new ReplicationDispatchedTimeoutException("The entry was dispatched and its quorum did not answer in time");
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).isTrue();

      // In its wait for the session before the session is released, so its baseline was read while the session was in flight
      final AtomicReference<Thread> secondThread = new AtomicReference<>();
      final Future<?> second = pool.submit(() -> {
        secondThread.set(Thread.currentThread());
        return runAsAClient(replicated, DDL);
      });
      awaitWaiting(secondThread);

      release.countDown();
      assertThatThrownBy(() -> first.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("did not answer in time");
      assertThatThrownBy(() -> second.get(60, TimeUnit.SECONDS)).as("not answered from a change whose fate is unknown")
          .hasStackTraceContaining("still being published").hasRootCauseInstanceOf(NeedRetryException.class);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(stateMachine.quarantineCause(db.getName())).as("the entry may still commit: no quarantine").isNull();
    assertThat(replicated.schemaSessionsInFlight()).isZero();
  }

  /**
   * The statement is refused on the outcome of the session it waited for, not on the quarantine it finds afterwards: a resync can
   * lift the quarantine before the statement reads it, and the object the statement found is gone by then.
   */
  @Test
  @Timeout(120)
  void aDdlThatWaitedForAFailedSessionIsRefusedEvenWhenTheResyncLiftedTheQuarantineFirst() throws Exception {
    final CountDownLatch publishing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      publishing.countDown();
      awaitUninterruptibly(release);
      throw new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down");
    });
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));
    // The session has quarantined by now, and the resync lands before the session settles
    beforeEndLeaderExclusive = () -> stateMachine.clearDivergedDatabase(db.getName());

    final ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = pool.submit(() -> runAsAClient(replicated, DDL));
      assertThat(publishing.await(60, TimeUnit.SECONDS)).isTrue();

      // In its wait for the session before the session is released, so its baseline was read while the session was in flight
      final AtomicReference<Thread> secondThread = new AtomicReference<>();
      final Future<?> second = pool.submit(() -> {
        secondThread.set(Thread.currentThread());
        return runAsAClient(replicated, DDL);
      });
      awaitWaiting(secondThread);

      release.countDown();
      assertThatThrownBy(() -> first.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("stepping down");
      assertThatThrownBy(() -> second.get(60, TimeUnit.SECONDS)).as("the session it waited for failed")
          .hasRootCauseInstanceOf(NeedRetryException.class);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
    assertThat(stateMachine.quarantineCause(db.getName())).as("lifted by the resync").isNull();
  }

  /** A session that fails before it reaches the log settles as well: a ticket left behind would delay every later DDL. */
  @Test
  @Timeout(60)
  void aSessionWhoseCallbackThrowsBeforeReachingTheLogLeavesNothingInFlight() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker).quorumTimeout(60_000L));

    assertThatThrownBy(() -> replicated.recordFileChanges(() -> {
      throw new IllegalStateException("the callback failed");
    })).hasStackTraceContaining("the callback failed");

    assertThat(replicated.schemaSessionsInFlight()).isZero();
    assertThat(broker.calls("replicateSchema")).as("it never reached the log").isEmpty();
    assertThat(stateMachine.isDatabaseDiverged(db.getName())).isFalse();
    // Answered, and not after a wait: the hang detector above is far below the quorum timeout
    replicated.command("sql", DDL).close();
    assertThat(db.getSchema().getType("Doc").existsProperty("f")).isTrue();
  }

  /**
   * The documented cost of the refusal after the statement ran: a DDL that published while an unrelated quarantine arose (another
   * unpublished change of this node) is refused although its own change is the cluster's, and once the resync has lifted the
   * quarantine, a retry without {@code IF NOT EXISTS} meets that change.
   */
  @Test
  void aDdlThatPublishedWhileAnUnrelatedQuarantineAroseIsRefusedAndItsChangeStays() {
    final AtomicBoolean quarantined = new AtomicBoolean();
    final FakeRaftTransactionBroker broker = quarantiningWhilePublishing(quarantined);
    final RaftReplicatedDatabase replicated = replicated(leader(broker));

    assertThatThrownBy(() -> replicated.command("sql", "CREATE PROPERTY Doc.p STRING")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining(REFUSAL);
    assertThat(quarantined.get()).isTrue();
    assertThat(broker.calls("replicateSchema")).as("its own change was published").hasSize(1);
    assertThat(db.getSchema().getType("Doc").existsProperty("p")).isTrue();

    stateMachine.clearDivergedDatabase(db.getName());
    assertThatThrownBy(() -> replicated.command("sql", "CREATE PROPERTY Doc.p STRING")).hasMessageContaining("already exists");
    replicated.command("sql", "CREATE PROPERTY Doc.p IF NOT EXISTS STRING").close();
  }

  /**
   * A script during which an unrelated quarantine arose has run, the statements ahead of its DDL included: it is refused, and not
   * as retryable, since a client honouring a retryable error would run them again.
   */
  @Test
  void aScriptDuringWhichAQuarantineAroseIsRefusedAsNotRetryable() {
    final AtomicBoolean quarantined = new AtomicBoolean();
    final FakeRaftTransactionBroker broker = quarantiningWhilePublishing(quarantined);
    final RaftReplicatedDatabase replicated = replicated(leader(broker));

    assertThatThrownBy(
        () -> replicated.command("sqlscript", "BEGIN; INSERT INTO Doc SET marker = 'ran'; COMMIT; CREATE PROPERTY Doc.p STRING;"))
        .isInstanceOf(CommandExecutionException.class).isNotInstanceOf(NeedRetryException.class)
        .hasMessageContaining("not repeated automatically");
    assertThat(quarantined.get()).isTrue();
    // The leader applies its own transaction from the apply thread, which the fake does not run: what reached the log says it ran
    assertThat(broker.calls("replicateTransaction")).as("the insert ahead of the DDL was committed").isNotEmpty();
    assertThat(broker.calls("replicateSchema")).as("and so was the DDL").hasSize(1);
  }

  /** A broker that publishes, while another unpublished change of this node is quarantined meanwhile (a failed compaction, say). */
  private FakeRaftTransactionBroker quarantiningWhilePublishing(final AtomicBoolean quarantined) {
    return new FakeRaftTransactionBroker().on("replicateSchema", args -> {
      quarantined.set(stateMachine.quarantineUnpublishedSchemaChange(db.getName(), "compaction",
          new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down")));
      return null;
    });
  }

  /** Until the thread is parked in a timed wait, which is where a statement waiting for the sessions in flight is. */
  private static void awaitWaiting(final AtomicReference<Thread> thread) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (thread.get() == null || thread.get().getState() != Thread.State.TIMED_WAITING) {
      assertThat(System.nanoTime() < deadline).as("the statement reached its wait").isTrue();
      Thread.sleep(5);
    }
  }

  private Object runAsAClient(final RaftReplicatedDatabase replicated, final String statement) {
    // A new thread is the node's own until a listener says otherwise
    ProtocolContext.set("http");
    try {
      replicated.command("sql", statement).close();
      return null;
    } finally {
      ProtocolContext.clear();
    }
  }

  private static void awaitUninterruptibly(final CountDownLatch latch) {
    try {
      latch.await(120, TimeUnit.SECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** A user bound on a client thread, as the wire listener that serves the request binds one. */
  private static SecurityDatabaseUser clientUser() {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "client";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    };
  }

  /** The leader refuses every schema entry: it is stepping down. */
  private static FakeRaftTransactionBroker refusingBroker() {
    return new FakeRaftTransactionBroker().fails("replicateSchema",
        new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down"));
  }

  private FakeRaftHAServer leader(final FakeRaftTransactionBroker broker) {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(7L)
        .transactionBroker(broker);
    stateMachine.setRaftHAServer(raft);
    return raft;
  }

  private RaftReplicatedDatabase replicated(final FakeRaftHAServer raft) {
    return new RaftReplicatedDatabase(TestServerHelper.unstartedServer(), db, raft);
  }
}
