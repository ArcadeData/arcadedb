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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.BasePage;
import com.arcadedb.server.ArcadeDBServer;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16213: the applied positions under {@code .raft} outlive the Raft storage they were counted in. After a format, the
 * first application entry of the log tells whether they are of this log or of another one, and a transaction that names a file
 * this copy never had is a divergence, not a page to skip.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PositionsOfAnotherRaftLogTest {
  private static final String   DB      = "db-log-identity";
  private static final String   CURRENT = "CreatedAfterTheSecondCreate";
  private static final long     FIRST   = 10L;
  private static final long     DROP    = 12L;
  private static final long     SECOND  = 13L;
  private static final ClientId LOG_A   = ClientId.randomId();
  private static final ClientId LOG_B   = ClientId.randomId();

  @TempDir
  private Path           serverDir;
  private ArcadeDBServer server;

  @BeforeEach
  void setUp() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, serverDir.toString());
    server = new ArcadeDBServer(config);
  }

  @AfterEach
  void tearDown() {
    if (server.existsDatabase(DB))
      ((DatabaseInternal) server.getDatabaseForOperator(DB)).getEmbedded().drop();
  }

  @Test
  void positionsOfAnotherLogAreForgotten() {
    applyHistory();

    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();
    assertNothingIsKnown(restarted);
    assertThat(restarted.hasNeverAppliedApplicationEntry()).as("the leftover file does not close the first-formation gate").isTrue();

    // The new log creates the database at a lower index than the boundary of the old one
    apply(restarted, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), 1L, LOG_B);

    assertThat(restarted.readPersistedAppliedIndex()).isEqualTo(1L);
    assertThat(restarted.readPersistedAppliedIndex(DB)).isEqualTo(1L);
    assertThat(restarted.appliedIndexes.appliedByPreviousSession(DB, 2L)).as("an entry of the new log").isFalse();
    assertThat(restarted.appliedIndexes.isOfEarlierIncarnation(DB, 2L)).as("an entry of the new log").isFalse();
    assertThat(restarted.hasNeverAppliedApplicationEntry()).isFalse();

    // Forgotten on disk too
    final ArcadeStateMachine again = newStateMachine();
    assertThat(again.readPersistedAppliedIndex(DB)).isEqualTo(1L);
    assertThat(again.appliedIndexes.arePositionsOfUnverifiedLog()).isFalse();
    assertThat(again.appliedIndexes.isOfEarlierIncarnation(DB, 2L)).isFalse();
  }

  @Test
  void positionsHoldWhenTheLeaderSendsTheSameLogAgain() {
    applyHistory();

    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();
    apply(restarted, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), FIRST, LOG_A);
    apply(restarted, RaftLogEntryCodec.encodeDropDatabaseEntry(DB), DROP, LOG_A);

    assertThat(server.existsDatabase(DB)).as("the drop of the earlier incarnation is skipped, as without the format").isTrue();
    assertThat(server.getDatabaseForOperator(DB).getSchema().existsType(CURRENT)).isTrue();
    assertThat(restarted.appliedIndexes.appliedByPreviousSession(DB, SECOND)).isTrue();
    assertThat(newStateMachine().appliedIndexes.arePositionsOfUnverifiedLog()).as("settled on disk").isFalse();
  }

  @Test
  void aRestartBeforeTheFirstEntryStillDoesNotTrustThePositions() {
    applyHistory();
    newStateMachine().appliedIndexes.raftStorageFormatted();

    // The storage exists now, so this start formats nothing
    final ArcadeStateMachine restarted = newStateMachine();
    assertThat(restarted.appliedIndexes.arePositionsOfUnverifiedLog()).isTrue();
    assertNothingIsKnown(restarted);
  }

  @Test
  void aFileThatDoesNotSayWhichLogItIsOfIsNotTrusted() throws Exception {
    // Written by a build that did not record the first entry of its log
    Files.createDirectories(serverDir.resolve(".raft"));
    Files.writeString(serverDir.resolve(".raft").resolve("applied-index"), "{\"global\":500,\"db\":{\"" + DB + "\":500}}");

    final ArcadeStateMachine sm = newStateMachine();
    assertThat(sm.appliedIndexes.appliedByPreviousSession(DB, 2L)).as("a plain restart trusts it").isTrue();
    sm.appliedIndexes.raftStorageFormatted();
    apply(sm, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), 1L, LOG_B);

    assertThat(sm.appliedIndexes.appliedByPreviousSession(DB, 2L)).isFalse();
    assertThat(sm.readPersistedAppliedIndex()).isEqualTo(1L);
  }

  @Test
  void anInstallSettlesThePositionsToo() {
    applyHistory();
    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();

    restarted.writePersistedAppliedIndexForAllDatabases(5L);

    assertThat(restarted.readPersistedAppliedIndex(DB)).isEqualTo(5L);
    assertThat(restarted.appliedIndexes.appliedByPreviousSession(DB, 6L)).isFalse();
    assertThat(restarted.appliedIndexes.arePositionsOfUnverifiedLog()).isFalse();
  }

  @Test
  void aQuarantineOutlivesTheLogItWasTakenIn() {
    final ArcadeStateMachine sm = applyHistory();
    sm.quarantine.quarantineDatabase(DB, DivergenceCause.APPLY_ERROR);

    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();
    apply(restarted, RaftLogEntryCodec.encodeInstallDatabaseEntry("other"), 1L, LOG_B);
    try {
      assertThat(restarted.isDatabaseDiverged(DB)).as("the copy is still the damaged one").isTrue();
    } finally {
      ((DatabaseInternal) server.getDatabaseForOperator("other")).getEmbedded().drop();
    }
  }

  @Test
  void aNodeWithNothingOnRecordHasNothingToVerify() {
    final ArcadeStateMachine sm = newStateMachine();
    sm.appliedIndexes.raftStorageFormatted();
    assertThat(sm.appliedIndexes.arePositionsOfUnverifiedLog()).isFalse();
    assertThat(serverDir.resolve(".raft").resolve("applied-index")).doesNotExist();
  }

  @Test
  void aTransactionOnAFileThisCopyNeverHadIsADivergence() {
    final ArcadeStateMachine sm = applyHistory();
    final DatabaseInternal db = (DatabaseInternal) server.getDatabaseForOperator(DB);
    final int neverSeen = db.getFileManager().getFiles().size();

    final CompletableFuture<?> result = applyRaw(sm,
        RaftLogEntryCodec.encodeTxEntry(DB, walPage(neverSeen), Collections.emptyMap()), SECOND + 1, LOG_A);

    assertThat(result).isCompletedExceptionally();
    assertThat(sm.isDatabaseDiverged(DB)).isTrue();
  }

  @Test
  void aTransactionOnADroppedFileIsStillSkipped() {
    final ArcadeStateMachine sm = applyHistory();
    final Database db = server.getDatabaseForOperator(DB);
    db.getSchema().createDocumentType("Dropped", 1);
    final int dropped = db.getSchema().getType("Dropped").getBuckets(false).get(0).getFileId();
    db.getSchema().dropType("Dropped");

    apply(sm, RaftLogEntryCodec.encodeTxEntry(DB, walPage(dropped), Collections.emptyMap()), SECOND + 1, LOG_A);

    assertThat(sm.isDatabaseDiverged(DB)).isFalse();
  }

  /** Create, drop, create again: the copy has a creation boundary at {@link #SECOND}. */
  private ArcadeStateMachine applyHistory() {
    final ArcadeStateMachine sm = newStateMachine();
    apply(sm, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), FIRST, LOG_A);
    apply(sm, RaftLogEntryCodec.encodeDropDatabaseEntry(DB), DROP, LOG_A);
    apply(sm, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), SECOND, LOG_A);
    server.getDatabaseForOperator(DB).getSchema().createDocumentType(CURRENT);
    return sm;
  }

  private static void assertNothingIsKnown(final ArcadeStateMachine sm) {
    assertThat(sm.readPersistedAppliedIndex()).isEqualTo(-1L);
    assertThat(sm.readPersistedAppliedIndex(DB)).isEqualTo(-1L);
    assertThat(sm.appliedIndexes.appliedByPreviousSession(DB, 2L)).isFalse();
    assertThat(sm.appliedIndexes.isOfEarlierIncarnation(DB, 2L)).isFalse();
    assertThat(sm.appliedIndexes.createdIndex(DB)).isNull();
  }

  private ArcadeStateMachine newStateMachine() {
    final ArcadeStateMachine sm = new ArcadeStateMachine();
    sm.setServer(server);
    return sm;
  }

  private static void apply(final ArcadeStateMachine sm, final ByteString payload, final long index, final ClientId client) {
    assertThat(applyRaw(sm, payload, index, client)).as("apply of index %d", index).isCompleted();
  }

  private static CompletableFuture<?> applyRaw(final ArcadeStateMachine sm, final ByteString payload, final long index,
      final ClientId client) {
    final LogEntryProto entry = LogEntryProto.newBuilder().setTerm(1L).setIndex(index).setStateMachineLogEntry(
        StateMachineLogEntryProto.newBuilder().setLogData(payload).setClientId(client.toByteString()).setCallId(index)).build();
    return sm.applyTransaction(TransactionContext.newBuilder().setStateMachine(sm).setLogEntry(entry).build());
  }

  /** One 4-byte segment of page 0 of {@code fileId}, at version 1. */
  private static byte[] walPage(final int fileId) {
    final int deltaSize = 4;
    final ByteBuffer buf = ByteBuffer.allocate(2 * Long.BYTES + 8 * Integer.BYTES + deltaSize);
    buf.putLong(1L).putLong(System.currentTimeMillis()).putInt(1).putInt(6 * Integer.BYTES + deltaSize);
    buf.putInt(fileId).putInt(0).putInt(BasePage.PAGE_HEADER_SIZE).putInt(BasePage.PAGE_HEADER_SIZE + deltaSize - 1);
    buf.putInt(1).putInt(BasePage.PAGE_HEADER_SIZE + deltaSize).put(new byte[deltaSize]);
    return buf.array();
  }
}
