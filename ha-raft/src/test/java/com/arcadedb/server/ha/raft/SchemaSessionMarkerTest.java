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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A schema session changes the proposer's copy (files, schema document) before its entry is published. A process that ends inside it
 * leaves a copy that no entry accounts for, and the replay after the restart takes the entry for one the previous session applied
 * and keeps what the copy holds: a leader killed during {@code DROP TYPE} came back with the type but not its bucket, or without an
 * index the cluster still has, and stayed that way. The session now leaves a marker for as long as it runs, and a start that finds
 * one quarantines the database so it is re-installed from the cluster.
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
    if (db != null && db.isOpen())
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
