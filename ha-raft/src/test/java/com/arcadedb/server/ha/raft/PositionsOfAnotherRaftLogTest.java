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
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.utility.FileUtils;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

  private final List<ArcadeStateMachine> stateMachines = new ArrayList<>();

  @BeforeEach
  void setUp() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, serverDir.toString());
    server = new ArcadeDBServer(config);
  }

  @AfterEach
  void tearDown() throws Exception {
    for (final ArcadeStateMachine sm : stateMachines)
      sm.close();
    if (server.existsDatabase(DB))
      ((DatabaseInternal) server.getDatabaseForOperator(DB)).getEmbedded().drop();
  }

  @Test
  void positionsOfAnotherLogAreForgotten() throws Exception {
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
  void positionsHoldWhenTheLeaderSendsTheSameLogAgain() throws Exception {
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
  void aRestartBeforeTheFirstEntryStillDoesNotTrustThePositions() throws Exception {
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
  void anInstallSettlesThePositionsToo() throws Exception {
    applyHistory();
    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();

    restarted.writePersistedAppliedIndexForAllDatabases(5L);

    assertThat(restarted.readPersistedAppliedIndex(DB)).isEqualTo(5L);
    assertThat(restarted.appliedIndexes.appliedByPreviousSession(DB, 6L)).isFalse();
    assertThat(restarted.appliedIndexes.arePositionsOfUnverifiedLog()).isFalse();
  }

  @Test
  void aQuarantineOutlivesTheLogItWasTakenIn() throws Exception {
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
  void aNodeWithNothingOnRecordHasNothingToVerify() throws Exception {
    final ArcadeStateMachine sm = newStateMachine();
    sm.appliedIndexes.raftStorageFormatted();
    assertThat(sm.appliedIndexes.arePositionsOfUnverifiedLog()).isFalse();
    assertThat(serverDir.resolve(".raft").resolve("applied-index")).doesNotExist();
  }

  @Test
  void aTransactionOnAFileThisCopyNeverHadIsADivergence() throws Exception {
    final ArcadeStateMachine sm = applyHistory();
    final DatabaseInternal db = (DatabaseInternal) server.getDatabaseForOperator(DB);
    final int neverSeen = db.getFileManager().getFiles().size();

    final CompletableFuture<?> result = applyRaw(sm,
        RaftLogEntryCodec.encodeTxEntry(DB, walPage(neverSeen), Collections.emptyMap()), SECOND + 1, LOG_A);

    assertThat(result).isCompletedExceptionally();
    assertThat(sm.isDatabaseDiverged(DB)).isTrue();
  }

  @Test
  void aTransactionOnADroppedFileIsStillSkipped() throws Exception {
    final ArcadeStateMachine sm = applyHistory();
    final Database db = server.getDatabaseForOperator(DB);
    db.getSchema().createDocumentType("Dropped", 1);
    final int dropped = db.getSchema().getType("Dropped").getBuckets(false).get(0).getFileId();
    db.getSchema().dropType("Dropped");

    apply(sm, RaftLogEntryCodec.encodeTxEntry(DB, walPage(dropped), Collections.emptyMap()), SECOND + 1, LOG_A);

    assertThat(sm.isDatabaseDiverged(DB)).isFalse();
  }

  @Test
  void aStorageIsNotFormattedWhenThePositionsCannotBeMarked() throws Exception {
    applyHistory();
    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.ensureAppliedIndexLoaded();
    makeUnwritable("applied-index");

    assertThatThrownBy(() -> restarted.appliedIndexes.raftStorageFormatted()).isInstanceOf(IOException.class)
        .hasMessageContaining("applied-index");
  }

  @Test
  void boundariesOfAnotherLogStayForgottenWhenTheirFileCannotBeWritten() throws Exception {
    applyHistory();
    final Path createdIndex = serverDir.resolve(".raft").resolve("created-index");
    final String ofTheOldLog = Files.readString(createdIndex);

    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();
    makeUnwritable("created-index");
    apply(restarted, RaftLogEntryCodec.encodeDropDatabaseEntry("unrelated"), 1L, LOG_B);
    assertThat(restarted.appliedIndexes.isCreatedIndexFilePending()).isTrue();

    // The process stops before a retry succeeds: the file is still the one of the old log
    FileUtils.deleteRecursively(createdIndex.toFile());
    Files.writeString(createdIndex, ofTheOldLog);
    final ArcadeStateMachine again = newStateMachine();
    assertThat(again.appliedIndexes.arePositionsOfUnverifiedLog()).isFalse();
    assertThat(again.appliedIndexes.isOfEarlierIncarnation(DB, 2L)).as("an entry of the new log").isFalse();

    // The next applied entry overwrites it, and what it holds from then on is trusted again
    again.appliedIndexes.recordDatabaseCreated(5L, "acquired");
    final ArcadeStateMachine last = newStateMachine();
    assertThat(last.appliedIndexes.isOfEarlierIncarnation(DB, 2L)).isFalse();
    assertThat(last.appliedIndexes.createdIndex("acquired")).isEqualTo(5L);
  }

  @Test
  void aDatabaseAcquiredBeforeTheFirstEntryLeavesTheOthersAlone() throws Exception {
    applyHistory();
    final ArcadeStateMachine acquiring = newStateMachine();
    acquiring.appliedIndexes.raftStorageFormatted();
    acquiring.appliedIndexes.recordDatabaseCreated(20L, "acquired");
    assertThat(acquiring.appliedIndexes.isOfEarlierIncarnation("acquired", 19L)).as("protected at once").isTrue();
    assertNothingIsKnown(acquiring);

    // Across a restart too, and the same log then gives the other database its positions back
    final ArcadeStateMachine restarted = newStateMachine();
    assertThat(restarted.appliedIndexes.isOfEarlierIncarnation("acquired", 19L)).isTrue();
    apply(restarted, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), FIRST, LOG_A);
    apply(restarted, RaftLogEntryCodec.encodeDropDatabaseEntry(DB), DROP, LOG_A);
    assertThat(server.existsDatabase(DB)).as("the drop of the earlier incarnation is still skipped").isTrue();

    final ArcadeStateMachine again = newStateMachine();
    assertThat(again.appliedIndexes.createdIndex(DB)).isEqualTo(SECOND);
    assertThat(again.appliedIndexes.createdIndex("acquired")).isEqualTo(20L);
  }

  @Test
  void theBoundaryOfAnAcquiredDatabaseHoldsOnAnotherLog() throws Exception {
    applyHistory();
    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();
    restarted.appliedIndexes.recordDatabaseCreated(20L, "acquired");
    apply(restarted, RaftLogEntryCodec.encodeDropDatabaseEntry("unrelated"), 1L, LOG_B);

    final ArcadeStateMachine again = newStateMachine();
    assertThat(again.appliedIndexes.createdIndex("acquired")).isEqualTo(20L);
    assertThat(again.appliedIndexes.createdIndex(DB)).isNull();
  }

  @Test
  void anAcquiredBoundarySurvivesAFailedWriteWhenTheLogIsTheSame() throws Exception {
    assertAcquiredBoundarySurvivesAFailedWrite(FIRST, LOG_A, SECOND);
  }

  @Test
  void anAcquiredBoundarySurvivesAFailedWriteWhenTheLogIsAnother() throws Exception {
    assertAcquiredBoundarySurvivesAFailedWrite(1L, LOG_B, null);
  }

  private void assertAcquiredBoundarySurvivesAFailedWrite(final long firstIndex, final ClientId log, final Long boundaryOfTheOther)
      throws Exception {
    applyHistory();
    final Path createdIndex = serverDir.resolve(".raft").resolve("created-index");
    final String beforeTheFormat = Files.readString(createdIndex);
    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();
    restarted.appliedIndexes.recordDatabaseCreated(20L, "acquired");
    makeUnwritable("created-index");
    apply(restarted, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), firstIndex, log);

    // The process stops before a retry succeeds
    FileUtils.deleteRecursively(createdIndex.toFile());
    Files.writeString(createdIndex, beforeTheFormat);
    final ArcadeStateMachine again = newStateMachine();
    assertThat(again.appliedIndexes.createdIndex("acquired")).isEqualTo(20L);
    if (boundaryOfTheOther != null)
      assertThat(again.appliedIndexes.createdIndex(DB)).isEqualTo(boundaryOfTheOther);
    else
      assertThat(again.appliedIndexes.isOfEarlierIncarnation(DB, 2L)).isFalse();

    // Once the file is written it is the one that counts again
    again.appliedIndexes.retryCreatedIndexFile();
    assertThat(again.appliedIndexes.isCreatedIndexFilePending()).isFalse();
    assertThat(Files.readString(createdIndex)).contains("acquired");
    assertThat(newStateMachine().appliedIndexes.createdIndex("acquired")).isEqualTo(20L);
  }

  @Test
  void theNewerOfTheTwoCopiesOfTheBoundariesIsRead() throws Exception {
    final ArcadeStateMachine sm = applyHistory();
    final Path createdIndex = serverDir.resolve(".raft").resolve("created-index");
    final Path appliedIndex = serverDir.resolve(".raft").resolve("applied-index");
    makeUnwritable("created-index");
    sm.appliedIndexes.recordDatabaseCreated(20L, "first");
    final String withTheOlderCopy = Files.readString(appliedIndex);
    assertThat(newStateMachine().appliedIndexes.createdIndex("first")).as("read from the copy").isEqualTo(20L);

    // The file is written again, and the process stops with the older copy still beside the positions
    FileUtils.deleteRecursively(createdIndex.toFile());
    sm.appliedIndexes.recordDatabaseCreated(21L, "second");
    assertThat(sm.appliedIndexes.isCreatedIndexFilePending()).isFalse();
    Files.writeString(appliedIndex, withTheOlderCopy);

    final ArcadeStateMachine again = newStateMachine();
    assertThat(again.appliedIndexes.createdIndex(DB)).isEqualTo(SECOND);
    assertThat(again.appliedIndexes.createdIndex("first")).isEqualTo(20L);
    assertThat(again.appliedIndexes.createdIndex("second")).isEqualTo(21L);
  }

  @Test
  void aDamagedCopyOfTheBoundariesNeitherStopsTheStartNorHidesTheOther() throws Exception {
    applyHistory();
    final Path createdIndex = serverDir.resolve(".raft").resolve("created-index");
    final Path appliedIndex = serverDir.resolve(".raft").resolve("applied-index");
    final String valid = Files.readString(createdIndex);

    // Every damaged copy starts with a valid boundary, which must go with the rest of it
    final String damagedBoundary = "{\"leaked\":7,\"" + DB + "\":true,\"/generation\":1000}";
    final String damagedGeneration = "{\"leaked\":7,\"" + DB + "\":7,\"/generation\":true}";
    for (final String damaged : List.of(damagedBoundary, damagedGeneration)) {
      // The file alone: the start goes on without any boundary
      Files.writeString(appliedIndex, new JSONObject().put("global", SECOND).toString());
      Files.writeString(createdIndex, damaged);
      assertBoundariesAfterARestart(null);

      // With a good copy beside the positions
      Files.writeString(appliedIndex,
          new JSONObject().put("global", SECOND).put("createdIndex", new JSONObject(valid)).toString());
      assertBoundariesAfterARestart(SECOND);

      // And the other way round
      Files.writeString(createdIndex, valid);
      Files.writeString(appliedIndex,
          new JSONObject().put("global", SECOND).put("createdIndex", new JSONObject(damaged)).toString());
      assertBoundariesAfterARestart(SECOND);
    }

    // The path a start with an empty Raft storage takes
    Files.writeString(createdIndex, damagedBoundary);
    newStateMachine().appliedIndexes.raftStorageFormatted();
    assertThat(newStateMachine().appliedIndexes.arePositionsOfUnverifiedLog()).isTrue();
  }

  private void assertBoundariesAfterARestart(final Long expected) throws Exception {
    final ArcadeStateMachine restarted = newStateMachine();
    assertThat(restarted.appliedIndexes.arePositionsOfUnverifiedLog()).as("the boundaries are readable").isFalse();
    assertThat(restarted.appliedIndexes.createdIndex(DB)).isEqualTo(expected);
    assertThat(restarted.appliedIndexes.createdIndex("leaked")).as("a boundary of the damaged copy").isNull();
  }

  @Test
  void anAcquiredBoundarySurvivesASecondFormatOnTheSameLog() throws Exception {
    final ArcadeStateMachine again = acquireThenFormatAgain();
    assertThat(again.appliedIndexes.createdIndex("acquired")).as("of the discarded log until told otherwise").isNull();
    apply(again, RaftLogEntryCodec.encodeInstallDatabaseEntry(DB), FIRST, LOG_A);

    assertThat(again.appliedIndexes.createdIndex("acquired")).isEqualTo(20L);
    final ArcadeStateMachine last = newStateMachine();
    assertThat(last.appliedIndexes.createdIndex("acquired")).isEqualTo(20L);
    assertThat(last.appliedIndexes.createdIndex(DB)).isEqualTo(SECOND);
  }

  @Test
  void anAcquiredBoundaryHidesNoEntryOfTheLogAfterASecondFormat() throws Exception {
    final ArcadeStateMachine again = acquireThenFormatAgain();
    apply(again, RaftLogEntryCodec.encodeDropDatabaseEntry("unrelated"), 1L, LOG_B);

    assertThat(again.appliedIndexes.isOfEarlierIncarnation("acquired", 2L)).as("an entry of the new log").isFalse();
    assertThat(newStateMachine().appliedIndexes.isOfEarlierIncarnation("acquired", 2L)).isFalse();
  }

  /** The node acquires a database before the first entry of its log, then loses its Raft storage once more. */
  private ArcadeStateMachine acquireThenFormatAgain() throws Exception {
    applyHistory();
    final ArcadeStateMachine acquiring = newStateMachine();
    acquiring.appliedIndexes.raftStorageFormatted();
    acquiring.appliedIndexes.recordDatabaseCreated(20L, "acquired");
    newStateMachine().appliedIndexes.raftStorageFormatted();
    return newStateMachine();
  }

  @Test
  void anInstallOfTheWholeNodeMakesNoOldBaselineACurrentOne() {
    final ArcadeStateMachine sm = applyHistory();
    sm.baselines.recordBootstrapBaseline(DB, new ArcadeStateMachine.BootstrapBaseline("old", 1L));

    final ArcadeStateMachine restarted = newStateMachine();
    assertThatNoException().isThrownBy(() -> restarted.appliedIndexes.raftStorageFormatted());
    assertThat(restarted.getBootstrapBaseline(DB).fingerprint()).as("the baseline is loaded").isEqualTo("old");
    restarted.writePersistedAppliedIndexForAllDatabases(5L);
    assertThat(restarted.appliedIndexes.arePositionsOfUnverifiedLog()).isFalse();
    assertThat(restarted.baselines.hasBaselineOfThisLog(DB)).isFalse();
  }

  @Test
  void aBaselineOfAnotherLogReleasesNoHoldOfABootstrapPass() throws Exception {
    final ArcadeStateMachine sm = applyHistory();
    sm.baselines.recordBootstrapBaseline(DB, new ArcadeStateMachine.BootstrapBaseline("old", 1L));

    final ArcadeStateMachine restarted = newStateMachine();
    restarted.appliedIndexes.raftStorageFormatted();
    restarted.bootstrapPasses.announceBootstrapPass("pass", List.of(DB), 60_000L);
    assertThat(restarted.bootstrapPasses.isBootstrapPassPending(DB)).isTrue();
    restarted.bootstrapPasses.concludeBootstrapPass("pass", List.of(DB));
    assertThat(restarted.bootstrapPasses.isBootstrapPassPending(DB)).as("its baseline is still on its way").isTrue();

    // The log is told apart by an entry of another database: the old baseline does not become a current one
    apply(restarted, RaftLogEntryCodec.encodeDropDatabaseEntry("unrelated"), 1L, LOG_B);
    restarted.bootstrapPasses.concludeBootstrapPass("pass", List.of(DB));
    assertThat(restarted.bootstrapPasses.isBootstrapPassPending(DB)).isTrue();

    restarted.baselines.recordBootstrapBaseline(DB, new ArcadeStateMachine.BootstrapBaseline("new", 2L));
    restarted.bootstrapPasses.concludeBootstrapPass("pass", List.of(DB));
    assertThat(restarted.bootstrapPasses.isBootstrapPassPending(DB)).isFalse();
  }

  /** A directory with a file in it stands where the state file goes: the atomic rename over it fails, whoever runs the test. */
  private void makeUnwritable(final String fileName) throws IOException {
    final Path file = serverDir.resolve(".raft").resolve(fileName);
    Files.deleteIfExists(file);
    Files.createDirectories(file);
    Files.writeString(file.resolve("in-the-way"), "x");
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
    stateMachines.add(sm);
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
