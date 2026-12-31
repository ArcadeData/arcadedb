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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.protocol.ClientId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A schema session changes the proposer's copy (files, schema document) before its entry is published. A process that ends inside it
 * leaves a copy that no entry accounts for, and the replay after the restart takes the entry for one the previous session applied
 * and keeps what the copy holds: a leader killed during {@code DROP TYPE} came back with the type but not its bucket, or without an
 * index the cluster still has, and stayed that way. The session now leaves a marker for as long as it runs, and for as long as
 * the schema file it changed is unsaved (a DDL inside a transaction), and a start that finds one quarantines the database so it is
 * re-installed from the cluster (issue #14592).
 */
class SchemaSessionMarkerTest {
  private static final String DB = "markedSession";

  @TempDir
  Path serverDir;

  private ArcadeDBServer server;
  private LocalDatabase  db;
  private Path           databases;

  @BeforeEach
  void setUp() {
    server = TestServerHelper.unstartedServer(serverDir, new ContextConfiguration());
    databases = Path.of(server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
    db = (LocalDatabase) new DatabaseFactory(databases.resolve(DB).toString()).create();
    db.getSchema().createDocumentType("Doc");
  }

  @AfterEach
  void tearDown() {
    if (db == null)
      return;
    if (!db.isOpen())
      // A test closed it: opened again so that it is dropped like the others
      db = (LocalDatabase) new DatabaseFactory(databases.resolve(DB).toString()).open();
    if (db.isTransactionActive())
      db.rollbackAllNested();
    db.drop();
  }

  private Path marker() {
    return databases.resolve(".raft").resolve(AppliedIndexFile.SCHEMA_SESSION_MARKER_PREFIX + DB);
  }

  @Test
  void theMarkerStandsWhileTheSchemaSessionRunsAndIsGoneWhenItEnds() {
    final ArcadeStateMachine stateMachine = stateMachine();
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine, new FakeRaftTransactionBroker()));
    final AtomicBoolean markedInside = new AtomicBoolean();

    replicated.recordFileChanges(() -> {
      markedInside.set(Files.exists(marker()));
      replicated.getSchema().createDocumentType("Created", 1);
      return null;
    });

    assertThat(markedInside).as("the marker while the callback changes the copy").isTrue();
    assertThat(marker()).as("the marker after the entry is published").doesNotExist();
    assertThat(stateMachine.quarantineCause(DB)).isNull();
  }

  /**
   * The marker brackets the whole rename (issue #14585), and stands already when the session that moves and publishes the files is
   * asked for (issue #15037).
   */
  @Test
  void theMarkerStandsFromTheFirstFileATypeRenameMoves() {
    final ArcadeStateMachine stateMachine = stateMachine();
    final AtomicReference<Boolean> markedBeforeTheSession = new AtomicReference<>();
    final RaftReplicatedDatabase replicated = new RaftReplicatedDatabase(server, db,
        leader(stateMachine, new FakeRaftTransactionBroker())) {
      @Override
      public <RET> RET recordFileChanges(final Callable<Object> callback) {
        // The session that moves the files and publishes the renames is not open yet
        markedBeforeTheSession.compareAndSet(null, Files.exists(marker()));
        return super.recordFileChanges(callback);
      }
    };

    replicated.command("sql", "ALTER TYPE Doc NAME Renamed");

    assertThat(markedBeforeTheSession.get()).as("the marker while only the copy knows the new names").isTrue();
    assertThat(marker()).as("the marker after the renames are published").doesNotExist();
    assertThat(stateMachine.quarantineCause(DB)).isNull();
  }

  @Test
  void aSessionThatEndsInTheQuarantineLeavesNoMarker() {
    final ArcadeStateMachine stateMachine = stateMachine();
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine, new FakeRaftTransactionBroker().fails("replicateSchema",
        new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down"))));

    assertThatThrownBy(() -> replicated.recordFileChanges(() -> {
      replicated.getSchema().createDocumentType("Created", 1);
      return null;
    })).isInstanceOf(NeedRetryException.class);

    assertThat(stateMachine.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(marker()).as("the quarantine is on record, the marker has done its work").doesNotExist();
  }

  /** The write of the quarantine is best effort: until it took, the marker is the only record a restart can read (issue #15900). */
  @Test
  void aRefusedSessionKeepsItsMarkerWhileItsQuarantineIsNotOnDisk() throws Exception {
    final ArcadeStateMachine stateMachine = stateMachine();
    final Path appliedIndex = refuseWritesOfTheAppliedIndex();
    try {
      final RaftReplicatedDatabase replicated = refusedSession(stateMachine);
      assertThat(marker()).as("a restart before the resync has nothing else to read the quarantine from").exists();

      // Nor does the end of a transaction, which saves the schema, take it
      replicated.begin();
      replicated.rollback();
      assertThat(marker()).exists();
    } finally {
      acceptWritesOfTheAppliedIndex(appliedIndex);
    }

    // The process ends here: the next start finds no quarantine, and raises it on the strength of the marker
    final ArcadeStateMachine restarted = stateMachine();
    leader(restarted, new FakeRaftTransactionBroker());
    assertThat(restarted.isDatabaseDiverged(DB)).isFalse();
    assertThat(restarted.quarantineDatabasesWithAnOpenSchemaSession()).containsExactly(DB);
    assertThat(marker()).doesNotExist();
    assertThat(stateMachine().isDatabaseDiverged(DB)).isTrue();
  }

  @Test
  void aLaterWriteOfTheQuarantineReleasesTheMarker() throws Exception {
    final ArcadeStateMachine stateMachine = stateMachine();
    final Path appliedIndex = refuseWritesOfTheAppliedIndex();
    final RaftReplicatedDatabase replicated;
    try {
      replicated = refusedSession(stateMachine);
    } finally {
      acceptWritesOfTheAppliedIndex(appliedIndex);
    }
    assertThat(marker()).exists();

    // Every write of the file carries the quarantines, the one of an entry applied for any database included
    synchronized (stateMachine.appliedIndexes.appliedIndexFileLock) {
      assertThat(stateMachine.appliedIndexes.persistAppliedIndexFile()).isTrue();
    }
    replicated.begin();
    replicated.rollback();

    assertThat(marker()).as("the quarantine is on record").doesNotExist();
    assertThat(stateMachine().isDatabaseDiverged(DB)).isTrue();
  }

  /** Lifted without a new copy: a marker left behind would bring back at the next start what was just lifted. */
  @Test
  void aQuarantineLiftedWithoutAResyncTakesTheMarkerItKeptWithIt() throws Exception {
    final ArcadeStateMachine accepted = stateMachine();
    Path appliedIndex = refuseWritesOfTheAppliedIndex();
    try {
      refusedSession(accepted);
      assertThatThrownBy(() -> accepted.quarantine.acceptDivergedDatabase(DB, "root")).isInstanceOf(IOException.class);
      assertThat(marker()).as("nothing was lifted").exists();
    } finally {
      acceptWritesOfTheAppliedIndex(appliedIndex);
    }
    assertThat(accepted.quarantine.acceptDivergedDatabase(DB, "root")).isNotNull();
    assertThat(marker()).as("the operator accepted this copy").doesNotExist();

    // The leader answered that it does not hold the database
    final ArcadeStateMachine cleared = stateMachine();
    appliedIndex = refuseWritesOfTheAppliedIndex();
    try {
      cleared.appliedIndexes.openSchemaSession(DB);
      cleared.markStateDiverged(DB, DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    } finally {
      acceptWritesOfTheAppliedIndex(appliedIndex);
    }
    assertThat(marker()).exists();
    cleared.clearDivergedDatabase(DB);
    assertThat(marker()).doesNotExist();
  }

  @Test
  void aMarkerLeftByAProcessThatEndedInsideASessionQuarantinesTheCopyAtTheNextStart() {
    // The previous run: the session opened its marker and the process ended before it could close it
    assertThat(stateMachine().appliedIndexes.openSchemaSession(DB)).isTrue();
    assertThat(marker()).exists();

    // This run
    final ArcadeStateMachine restarted = stateMachine();
    leader(restarted, new FakeRaftTransactionBroker());
    final List<String> quarantined = restarted.quarantineDatabasesWithAnOpenSchemaSession();

    assertThat(quarantined).containsExactly(DB);
    assertThat(restarted.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(marker()).doesNotExist();
    assertThat(stateMachine().isDatabaseDiverged(DB)).as("the quarantine survives the next restart").isTrue();
  }

  @Test
  void theMarkerStaysWhileTheQuarantineItRaisedIsNotOnDisk() throws Exception {
    assertThat(stateMachine().appliedIndexes.openSchemaSession(DB)).isTrue();
    // The file of the quarantines cannot be replaced by a write: a directory with something in it stands in its place
    final Path appliedIndex = databases.resolve(".raft").resolve("applied-index");
    Files.createDirectories(appliedIndex.resolve("occupied"));
    try {
      final ArcadeStateMachine restarted = stateMachine();
      leader(restarted, new FakeRaftTransactionBroker());

      assertThat(restarted.quarantineDatabasesWithAnOpenSchemaSession()).containsExactly(DB);

      assertThat(restarted.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
      assertThat(marker()).as("a restart before the resync has nothing else to read the quarantine from").exists();
    } finally {
      Files.delete(appliedIndex.resolve("occupied"));
      Files.delete(appliedIndex);
    }

    // The next start: the quarantine was not on disk, the marker raises it again, and this time it is written
    final ArcadeStateMachine next = stateMachine();
    leader(next, new FakeRaftTransactionBroker());
    assertThat(next.isDatabaseDiverged(DB)).as("the quarantine did not survive").isFalse();
    assertThat(next.quarantineDatabasesWithAnOpenSchemaSession()).containsExactly(DB);
    assertThat(marker()).doesNotExist();
    assertThat(stateMachine().isDatabaseDiverged(DB)).isTrue();
  }

  @Test
  void aMarkerOfADatabaseThatIsGoneIsDiscardedAndQuarantinesNothing() {
    final ArcadeStateMachine stateMachine = stateMachine();
    assertThat(stateMachine.appliedIndexes.openSchemaSession("dropped")).isTrue();
    leader(stateMachine, new FakeRaftTransactionBroker());

    assertThat(stateMachine.quarantineDatabasesWithAnOpenSchemaSession()).isEmpty();

    assertThat(stateMachine.appliedIndexes.databasesWithOpenSchemaSession()).isEmpty();
  }

  @Test
  void theOnlyVoterIsNotQuarantinedAndTheMarkerIsDiscarded() {
    assertThat(stateMachine().appliedIndexes.openSchemaSession(DB)).isTrue();
    final ArcadeStateMachine restarted = stateMachine();
    leader(restarted, new FakeRaftTransactionBroker()).returns("isSoleVoter", true);

    assertThat(restarted.quarantineDatabasesWithAnOpenSchemaSession()).isEmpty();

    assertThat(restarted.quarantineCause(DB)).as("there is no peer to resync from").isNull();
    assertThat(marker()).doesNotExist();
  }

  @Test
  void aSchemaChangePublishedInsideATransactionKeepsTheMarkerUntilTheFileIsWritten() throws Exception {
    final ArcadeStateMachine stateMachine = stateMachine();
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine, new FakeRaftTransactionBroker()));

    // The HTTP layer runs every command in a transaction, which postpones the save of schema.json to its end: after the entry is
    // published. The file is written once for the transaction, not once per DDL, so what covers a leader that dies in between is the
    // marker, which a start quarantines the copy on
    replicated.begin();
    try {
      replicated.getSchema().createDocumentType("CreatedInATransaction", 1);
      replicated.getSchema().createDocumentType("CreatedInATransaction2", 1);

      assertThat(marker()).as("the schema is not on disk yet, so the session left its marker").exists();
      assertThat(Files.readString(Path.of(db.getDatabasePath()).resolve("schema.json"))).doesNotContain("CreatedInATransaction");
    } finally {
      replicated.commit();
    }

    assertThat(marker()).as("the transaction wrote the file").doesNotExist();
    assertThat(Files.readString(Path.of(db.getDatabasePath()).resolve("schema.json"))).contains("CreatedInATransaction2");
  }

  @Test
  void aLeaderThatEndsInsideThatTransactionIsQuarantinedAtTheNextStart() {
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine(), new FakeRaftTransactionBroker()));
    replicated.begin();
    replicated.getSchema().createDocumentType("CreatedInATransaction", 1);
    assertThat(marker()).exists();

    // The process ends here: this run's state machine is the next one
    final ArcadeStateMachine restarted = stateMachine();
    leader(restarted, new FakeRaftTransactionBroker());
    assertThat(restarted.quarantineDatabasesWithAnOpenSchemaSession()).containsExactly(DB);

    replicated.rollback();
  }

  @Test
  void aRollbackAfterAPublishedSchemaChangeRemovesTheMarker() throws Exception {
    final ArcadeStateMachine stateMachine = stateMachine();
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine, new FakeRaftTransactionBroker()));

    replicated.begin();
    replicated.getSchema().createDocumentType("RolledBack", 1);
    assertThat(marker()).as("published, and the schema file waits for the end of the transaction").exists();

    // A schema change is not transactional: the rollback writes the file like a commit does, and nothing is left to tell a start
    replicated.rollback();

    assertThat(schemaFile()).contains("RolledBack");
    assertThat(marker()).as("a crash from here on must not resync a copy that matches the log").doesNotExist();
    assertThat(stateMachine.quarantineDatabasesWithAnOpenSchemaSession()).isEmpty();
  }

  @Test
  void aRollbackOfEveryNestedTransactionRemovesTheMarker() throws Exception {
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine(), new FakeRaftTransactionBroker()));

    // The HTTP handler ends a request that failed with this one
    replicated.begin();
    replicated.begin();
    replicated.getSchema().createDocumentType("RolledBackNested", 1);
    assertThat(marker()).exists();

    replicated.rollbackAllNested();

    assertThat(schemaFile()).contains("RolledBackNested");
    assertThat(marker()).doesNotExist();
  }

  @Test
  void closingTheDatabaseWithTheSchemaUnsavedWritesItAndRemovesTheMarker() throws Exception {
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine(), new FakeRaftTransactionBroker()));
    replicated.begin();
    replicated.getSchema().createDocumentType("ClosedUnsaved", 1);
    assertThat(marker()).exists();

    // The close used to ask the closed database for its schema, which it refuses, so it threw and left the marker
    replicated.close();

    assertThat(schemaFile()).contains("ClosedUnsaved");
    assertThat(marker()).doesNotExist();
  }

  @Test
  void theMarkerStandsUntilTheFileHoldsWhatEverySessionPublished() throws Exception {
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine(), new FakeRaftTransactionBroker()));

    // Two sessions in two transactions, on two threads: one marker for the database, which neither end may remove while the
    // file lacks a published change
    final CountDownLatch otherCreated = new CountDownLatch(1);
    final CountDownLatch otherMayCommit = new CountDownLatch(1);
    final AtomicReference<Throwable> otherFailure = new AtomicReference<>();
    final Thread other = new Thread(() -> {
      try {
        replicated.begin();
        replicated.getSchema().createDocumentType("OfTheOtherTransaction", 1);
        otherCreated.countDown();
        otherMayCommit.await();
        replicated.commit();
      } catch (final Throwable t) {
        otherFailure.set(t);
        otherCreated.countDown();
      }
    }, "issue14592-other-transaction");
    other.start();
    try {
      assertThat(otherCreated.await(60, TimeUnit.SECONDS)).isTrue();
      assertThat(otherFailure.get()).isNull();
      assertThat(marker()).exists();

      replicated.begin();
      replicated.getSchema().createDocumentType("OfThisTransaction", 1);
      assertThat(marker()).as("the session of this transaction ended, neither change is in the file").exists();
      assertThat(schemaFile()).doesNotContain("OfTheOtherTransaction").doesNotContain("OfThisTransaction");

      // A save writes the whole schema, the other transaction's change included: the file is level with the log from here
      replicated.commit();
      assertThat(schemaFile()).contains("OfTheOtherTransaction").contains("OfThisTransaction");
      assertThat(marker()).doesNotExist();
    } finally {
      otherMayCommit.countDown();
      other.join(60_000);
    }
    assertThat(otherFailure.get()).isNull();
    assertThat(marker()).doesNotExist();
  }

  @Test
  void aCommitThatDrainsAheadOfANewSessionDoesNotRemoveItsMarker() throws Exception {
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine(), new FakeRaftTransactionBroker()));

    // The committer: a schema change inside a transaction leaves the marker standing, and its commit is then held between the
    // recording-session gate and the read lock, where the next session finds it in flight and waits for it (issue #12098)
    final CountDownLatch created = new CountDownLatch(1);
    final CountDownLatch mayCommit = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread committer = new Thread(() -> {
      try {
        replicated.begin();
        replicated.getSchema().createDocumentType("OfTheDrainingCommit", 1);
        created.countDown();
        mayCommit.await();
        replicated.commit();
      } catch (final Throwable t) {
        failure.set(t);
        created.countDown();
      }
    }, "issue14592-draining-commit");

    final CountDownLatch writeLockHeld = new CountDownLatch(1);
    final CountDownLatch releaseWriteLock = new CountDownLatch(1);
    final Thread writeLockHolder = new Thread(() -> db.executeInWriteLock(() -> {
      writeLockHeld.countDown();
      releaseWriteLock.await();
      return null;
    }), "issue14592-write-lock");

    final AtomicBoolean markedInside = new AtomicBoolean();
    final Thread session = new Thread(() -> {
      try {
        replicated.recordFileChanges(() -> {
          markedInside.set(Files.exists(marker()));
          replicated.getSchema().createDocumentType("OfTheNextSession", 1);
          return null;
        });
      } catch (final Throwable t) {
        failure.compareAndSet(null, t);
      }
    }, "issue14592-next-session");

    try {
      committer.start();
      assertThat(created.await(60, TimeUnit.SECONDS)).isTrue();
      assertThat(failure.get()).isNull();
      assertThat(marker()).exists();

      writeLockHolder.start();
      assertThat(writeLockHeld.await(60, TimeUnit.SECONDS)).isTrue();
      mayCommit.countDown();
      awaitParked(committer);

      // The session writes its marker and then waits for the commit above
      session.start();
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      while (db.getFileManager().getRecordedChanges() == null && System.nanoTime() < deadline)
        Thread.sleep(2);
      assertThat(db.getFileManager().getRecordedChanges()).as("the session is open").isNotNull();
      awaitParked(session);
    } finally {
      // The commit saves the schema its own transaction left unsaved: the file is clean, and the marker is the open session's
      releaseWriteLock.countDown();
      mayCommit.countDown();
      committer.join(60_000);
      session.join(60_000);
      writeLockHolder.join(60_000);
    }

    assertThat(failure.get()).isNull();
    assertThat(markedInside).as("the marker while the session that wrote it changes the copy").isTrue();
    assertThat(marker()).doesNotExist();
  }

  @Test
  void aSaveThatCompletesWhileASessionIsOpenLeavesItsMarker() {
    final AppliedIndexFile files = stateMachine().appliedIndexes;
    final SchemaSessionMarker sessionMarker = new SchemaSessionMarker(DB, () -> files);

    sessionMarker.sessionOpened();
    sessionMarker.sessionEnded(() -> true);
    assertThat(marker()).as("the schema of the first session is unsaved").exists();

    sessionMarker.sessionOpened();
    sessionMarker.schemaSaved(() -> false);
    assertThat(marker()).as("the save was of the first session's schema: the second is changing the copy").exists();

    sessionMarker.sessionEnded(() -> false);
    assertThat(marker()).doesNotExist();
    assertThat(sessionMarker.isOnDisk()).isFalse();
  }

  @Test
  void aSessionWhoseMarkerCannotBeWrittenStillRuns() throws Exception {
    final ArcadeStateMachine stateMachine = stateMachine();
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine, new FakeRaftTransactionBroker()));
    // No directory can be created over a file: the write of the marker fails
    final Path raftDir = databases.resolve(".raft");
    assertThat(raftDir).doesNotExist();
    Files.createFile(raftDir);
    try {
      assertThat(stateMachine.appliedIndexes.openSchemaSession(DB)).isFalse();

      replicated.recordFileChanges(() -> {
        replicated.getSchema().createDocumentType("Unmarked", 1);
        return null;
      });
      replicated.begin();
      replicated.getSchema().createDocumentType("UnmarkedInATransaction", 1);
      replicated.commit();

      assertThat(replicated.getSchema().existsType("Unmarked")).isTrue();
      assertThat(schemaFile()).contains("Unmarked").contains("UnmarkedInATransaction");
      assertThat(stateMachine.quarantineCause(DB)).isNull();
      assertThat(stateMachine.appliedIndexes.databasesWithOpenSchemaSession()).isEmpty();
    } finally {
      Files.delete(raftDir);
    }
  }

  @Test
  void aDroppedDatabaseTakesItsMarkerWithIt() {
    final ArcadeStateMachine stateMachine = stateMachine();
    assertThat(stateMachine.appliedIndexes.openSchemaSession("dropped14592")).isTrue();
    assertThat(stateMachine.appliedIndexes.openSchemaSession(DB)).isTrue();

    stateMachine.applyDropDatabaseEntry(RaftLogEntryCodec.decode(RaftLogEntryCodec.encodeDropDatabaseEntry("dropped14592")));

    // A database created under the name before the next start is not the copy the marker spoke of
    assertThat(stateMachine.appliedIndexes.databasesWithOpenSchemaSession()).containsExactly(DB);
    stateMachine.appliedIndexes.closeSchemaSession(DB);
  }

  @Test
  void aCopyReplacedByTheLeadersTakesItsMarkerWithIt() throws Exception {
    final ArcadeStateMachine stateMachine = stateMachine();
    assertThat(stateMachine.appliedIndexes.openSchemaSession(DB)).isTrue();

    stateMachine.runUnderInstallGate(DB, () -> {
    });

    assertThat(marker()).as("the copy is the leader's now").doesNotExist();
  }

  /** Waits for {@code thread} to stay parked (on a lock, or in the short sleeps of a wait loop) for a tenth of a second. */
  private static void awaitParked(final Thread thread) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    int parked = 0;
    while (parked < 20 && System.nanoTime() < deadline) {
      final Thread.State state = thread.getState();
      parked = state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING ? parked + 1 : 0;
      Thread.sleep(5);
    }
    assertThat(parked).as("thread %s parked", thread.getName()).isEqualTo(20);
  }

  /** Runs a schema session whose entry is refused, which quarantines the database. */
  private RaftReplicatedDatabase refusedSession(final ArcadeStateMachine stateMachine) {
    final RaftReplicatedDatabase replicated = replicated(leader(stateMachine, new FakeRaftTransactionBroker().fails("replicateSchema",
        new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down"))));
    assertThatThrownBy(() -> replicated.recordFileChanges(() -> {
      replicated.getSchema().createDocumentType("Created", 1);
      return null;
    })).isInstanceOf(NeedRetryException.class);
    assertThat(stateMachine.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    return replicated;
  }

  /** No write can replace the file of the quarantines: a directory with something in it stands in its place. */
  private Path refuseWritesOfTheAppliedIndex() throws IOException {
    final Path appliedIndex = databases.resolve(".raft").resolve("applied-index");
    Files.deleteIfExists(appliedIndex);
    Files.createDirectories(appliedIndex.resolve("occupied"));
    return appliedIndex;
  }

  private static void acceptWritesOfTheAppliedIndex(final Path appliedIndex) throws IOException {
    Files.delete(appliedIndex.resolve("occupied"));
    Files.delete(appliedIndex);
  }

  private String schemaFile() throws Exception {
    return Files.readString(Path.of(db.getDatabasePath()).resolve("schema.json"));
  }

  private ArcadeStateMachine stateMachine() {
    final ArcadeStateMachine stateMachine = new ArcadeStateMachine() {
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
    };
    stateMachine.setServer(server);
    return stateMachine;
  }

  private FakeRaftHAServer leader(final ArcadeStateMachine stateMachine, final FakeRaftTransactionBroker broker) {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(7L)
        .transactionBroker(broker);
    stateMachine.setRaftHAServer(raft);
    return raft;
  }

  private RaftReplicatedDatabase replicated(final FakeRaftHAServer raft) {
    return new RaftReplicatedDatabase(server, db, raft);
  }
}
