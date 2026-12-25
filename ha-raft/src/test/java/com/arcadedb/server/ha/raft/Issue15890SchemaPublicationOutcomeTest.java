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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15890, follow-up of #15257: what the leader learns about a schema change it published is told by its own publishing entry
 * only. A split change whose publishing chunk was never sent is known to be unpublished, so it is quarantined like a refused one
 * instead of holding every later DDL off for an outcome no entry can tell; and an entry of another session does not settle a
 * publication whose own entry is not dispatched yet.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15890SchemaPublicationOutcomeTest {
  private static final String DB           = "issue15890";
  private static final long   TERM         = 7L;
  private static final long   SHORT_QUORUM = 300L;
  /** Above a bucket page, which a compaction ships whole. */
  private static final long   CAP          = 256 * 1024L;

  @TempDir
  Path tempDir;

  private LocalDatabase      db;
  private ArcadeStateMachine stateMachine;

  @BeforeEach
  void setUp() {
    db = (LocalDatabase) new DatabaseFactory(tempDir.resolve(DB).toString()).create();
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
        return TERM;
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

  // ---------------------------------------------------------------------------------------------------------------
  // A split change whose publishing chunk was never sent
  // ---------------------------------------------------------------------------------------------------------------

  /** The first chunk times out, or misses its ALL quorum: the publishing one is never sent, and the broker says so. */
  @Test
  void aSplitChangeWhoseEarlierChunkHasNoAnswerIsADefiniteRefusal() {
    for (final RuntimeException failure : List.of(new ReplicationDispatchedTimeoutException("no answer"),
        new MajorityCommittedAllFailedException("ALL quorum not reached", null, 100L))) {
      final ChunkBroker broker = new ChunkBroker(chunk -> chunk == 0 ? failure : null);
      final int[] mayHaveCommitted = { 0 };

      assertThatThrownBy(() -> ship(broker, () -> ++mayHaveCommitted[0])).isInstanceOf(QuorumNotReachedException.class)
          .hasMessageContaining(DB)
          .satisfies(e -> assertThat(RaftReplicatedDatabase.isIndeterminatePublishFailure(e)).isFalse())
          .satisfies(e -> assertThat(e.getSuppressed()).containsExactly(failure));

      assertThat(broker.sent).as("nothing follows the chunk that failed").hasSize(1);
      assertThat(broker.sent.getFirst().moreChunksFollow()).isTrue();
      assertThat(mayHaveCommitted[0]).as("the chunk may be on the followers: the change is not one that reached nobody")
          .isEqualTo(1);
    }
  }

  /** The publishing chunk was sent: its outcome is as unknown as the one of an entry that was not split. */
  @Test
  void aSplitChangeWhosePublishingChunkHasNoAnswerStaysUnknown() {
    final ReplicationDispatchedTimeoutException timeout = new ReplicationDispatchedTimeoutException("no answer");
    final int chunks = countChunks();
    final ChunkBroker broker = new ChunkBroker(chunk -> chunk == chunks - 1 ? timeout : null);

    assertThatThrownBy(() -> ship(broker, null)).isSameAs(timeout);
    assertThat(broker.sent).hasSize(chunks);
    assertThat(broker.sent.getLast().moreChunksFollow()).isFalse();
  }

  /** The session of such a change quarantines the database at once and leaves nothing for a later DDL to wait for. */
  @Test
  void aSessionWhosePublishingChunkWasNeverSentQuarantinesInsteadOfHoldingDdlOff() {
    final ChunkBroker broker = new ChunkBroker(chunk -> chunk == 0 ? new ReplicationDispatchedTimeoutException("no answer") : null) {
      /** No instalment ahead of the final entry: what the session commits stays buffered, and it is the final entry that splits. */
      @Override
      long walChunkBudget() {
        return Long.MAX_VALUE;
      }
    };
    final FakeRaftHAServer raft = leader(broker);
    final RaftReplicatedDatabase replicated = replicated(raft);

    assertThatThrownBy(() -> replicated.recordFileChanges(() -> {
      db.getSchema().getType("Doc").createProperty("f", String.class);
      insertMoreThanAnEntryHolds(replicated);
      return null;
    })).isInstanceOf(QuorumNotReachedException.class);

    assertThat(broker.sent).as("the change was split and its first chunk was the last one sent").hasSize(1);
    assertThat(broker.sent.getFirst().moreChunksFollow()).isTrue();
    assertThat(replicated.unsettledSchemaPublications()).as("no entry can settle it, so nothing waits for one").isZero();
    assertThat(stateMachine.isPublicationPending(DB)).isFalse();
    assertThat(stateMachine.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(raft.calls("handOffLeadershipToResync")).hasSize(1);
  }

  /**
   * A chunk of a compaction committed without its ALL quorum: read as the publishing entry's, that failure made the leader persist
   * a swap no other node was told about.
   */
  @Test
  void aCompactionWhosePublishingChunkWasNeverSentIsNotPersisted() {
    final ChunkBroker broker = new ChunkBroker(
        chunk -> chunk == 0 ? new MajorityCommittedAllFailedException("ALL quorum not reached", null, 100L) : null);
    final RaftReplicatedDatabase replicated = replicated(leader(broker));
    final boolean[] persisted = { false };

    assertThatThrownBy(() -> replicated.runWithCompactionReplication(() -> {
      insertMoreThanAnEntryHolds(replicated);
      replicated.runOnceCompactionIsPublished(-1, () -> persisted[0] = true);
      return true;
    })).isInstanceOf(QuorumNotReachedException.class);

    assertThat(broker.sent).hasSize(1);
    assertThat(broker.sent.getFirst().moreChunksFollow()).isTrue();
    assertThat(persisted[0]).as("the swap of an unpublished compaction").isFalse();
    assertThat(stateMachine.quarantineCause(DB)).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
  }

  // ---------------------------------------------------------------------------------------------------------------
  // A publication settled by the entry of another session
  // ---------------------------------------------------------------------------------------------------------------

  /** Registered, its entry not known yet: no entry in the log can be its own. */
  @Test
  void aPublicationWithNoIdentityIsSettledByNoEntry() throws Exception {
    final ArcadeStateMachine.PendingPublication pending = stateMachine.expectPublication(DB, TERM);
    applyOwn(RaftLogEntryCodec.encodeSchemaEntry(DB, "{\"other\":1}", Map.of(), Map.of()), 100L);
    assertThat(pending.isSettled()).as("the entry of another session").isFalse();
    assertThat(stateMachine.lowestUnpersistedPublication()).isEqualTo(Long.MAX_VALUE);

    pending.identify("{\"own\":1}");
    applyOwn(RaftLogEntryCodec.encodeSchemaEntry(DB, "{\"other\":2}", Map.of(), Map.of()), 101L);
    assertThat(pending.isSettled()).isFalse();
    applyOwn(RaftLogEntryCodec.encodeSchemaEntry(DB, "{\"own\":1}", Map.of(), Map.of()), 102L);
    assertThat(pending.awaitOutcome(0L)).isTrue();
  }

  /** An entry that carries a delta has an empty document: it is not the entry of a change that moved files only. */
  @Test
  void aPublicationWithNoSchemaIsNotSettledByADelta() throws Exception {
    final ArcadeStateMachine.PendingPublication pending = stateMachine.expectPublication(DB, TERM);
    pending.identify("");
    applyOwn(RaftLogEntryCodec.encodeSchemaEntry(DB, "", Map.of(), Map.of(), List.of(), List.of(), List.of(), false, List.of(),
        new SchemaDelta.Payload(1L, "{}")), 100L);
    assertThat(pending.isSettled()).isFalse();
    applyOwn(RaftLogEntryCodec.encodeSchemaEntry(DB, "", Map.of(), Map.of()), 101L);
    assertThat(pending.awaitOutcome(0L)).isTrue();
  }

  /**
   * The wide window: a compaction ships its sealed slices before its publishing entry exists. The entry of an earlier session that
   * applies meanwhile must not stand for the compaction's own, which then times out and is truncated.
   */
  @Test
  void anEntryAppliedWhileACompactionShipsItsSlicesDoesNotPublishTheCompaction() {
    final int[] slices = { 0 };
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker().on("replicateSealedChunk", args -> {
      if (slices[0]++ == 0)
        applyOwn(RaftLogEntryCodec.encodeSchemaEntry(DB, "{\"other\":1}", Map.of(), Map.of()), 100L);
      return null;
    }).on("replicateSchema", args -> {
      stateMachine.notifyTermIndexUpdated(TERM + 1, 101L);
      throw new ReplicationDispatchedTimeoutException("no answer");
    });
    final FakeRaftHAServer raft = leader(broker);
    raft.getConfiguration().setValue(GlobalConfiguration.HA_TS_MAX_SEALED_INLINE_SIZE, 64 * 1024);
    final RaftReplicatedDatabase replicated = replicated(raft);

    assertThatThrownBy(() -> replicated.runWithCompactionReplication(() -> {
      replicated.recordTimeSeriesSealedChange("Sensor", 0, "Sensor_0.ts.sealed", new byte[256 * 1024]);
      return true;
    })).isInstanceOf(ReplicationDispatchedTimeoutException.class);

    assertThat(slices[0]).as("the slices went out ahead of the publishing entry").isPositive();
    assertThat(stateMachine.quarantineCause(DB)).as("its own entry was truncated")
        .isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
  }

  // ---------------------------------------------------------------------------------------------------------------

  private static void insertMoreThanAnEntryHolds(final RaftReplicatedDatabase replicated) {
    final Random random = new Random(15890);
    for (int i = 0; i < 4; i++)
      replicated.transaction(() -> {
        final byte[] payload = new byte[(int) CAP / 4];
        random.nextBytes(payload);
        replicated.newDocument("Doc").set("payload", payload).save();
      });
  }

  private static void ship(final RaftTransactionBroker broker, final Runnable onEntryCommitted) {
    final Random random = new Random(15890);
    final List<byte[]> wal = new ArrayList<>();
    final List<Map<Integer, Integer>> deltas = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final byte[] entry = new byte[(int) CAP / 2];
      random.nextBytes(entry);
      wal.add(entry);
      deltas.add(Map.of());
    }
    broker.replicateSchema(DB, "{}", Map.of(1, "file.1"), Map.of(), wal, deltas, List.of(), List.of(), null, Map.of(),
        onEntryCommitted);
  }

  private static int countChunks() {
    final ChunkBroker broker = new ChunkBroker(chunk -> null);
    ship(broker, null);
    assertThat(broker.sent).as("the change is split").hasSizeGreaterThan(1);
    return broker.sent.size();
  }

  /** Applies {@code payload} as an entry this node proposed (the apply skips it). */
  private void applyOwn(final ByteString payload, final long index) {
    final LogEntryProto logEntry = LogEntryProto.newBuilder().setTerm(TERM).setIndex(index)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(payload).build()).build();
    // On the built context: the builder drops a context it is given together with a log entry
    final TransactionContext trx = TransactionContext.newBuilder().setStateMachine(stateMachine).setLogEntry(logEntry).build();
    trx.setStateMachineContext(Boolean.TRUE);
    assertThat(stateMachine.applyTransaction(trx).isCompletedExceptionally()).isFalse();
  }

  private FakeRaftHAServer leader(final RaftTransactionBroker broker) {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(TERM)
        .transactionBroker(broker).quorumTimeout(SHORT_QUORUM);
    stateMachine.setRaftHAServer(raft);
    return raft;
  }

  private RaftReplicatedDatabase replicated(final FakeRaftHAServer raft) {
    return new RaftReplicatedDatabase(TestServerHelper.unstartedServer(), db, raft);
  }

  /** The real broker, splitting at {@link #CAP}, over a log that answers each entry with the failure given for its position. */
  private static class ChunkBroker extends RaftTransactionBroker {
    private final List<RaftLogEntryCodec.DecodedEntry> sent = new ArrayList<>();
    private final IntFunction<RuntimeException>        failureOf;

    private ChunkBroker(final IntFunction<RuntimeException> failureOf) {
      super(null, Quorum.MAJORITY, SHORT_QUORUM);
      this.failureOf = failureOf;
      // No client to send to: the entries end in submitEntry below
      stop();
    }

    @Override
    long maxEntrySize() {
      return CAP;
    }

    @Override
    void submitEntry(final byte[] entry) {
      sent.add(RaftLogEntryCodec.decode(ByteString.copyFrom(entry)));
      final RuntimeException failure = failureOf.apply(sent.size() - 1);
      if (failure != null)
        throw failure;
    }
  }
}
