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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.server.TestServerHelper;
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
import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16394 on a cluster: a leader killed in the middle of an index compaction keeps, past the pages the header of the compacted file
 * publishes, pages no other node has. Whatever role it has after the restart, the next compaction must leave every node with the same
 * index.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CompactionAfterAKilledRoundTest {
  private static final String DB         = "issue16394";
  private static final String INDEX_NAME = "Work[id]";
  private static final int    ROUND      = 4_000;
  private static final int    PAGE_SIZE  = 4 * 1024;
  private static final long   TERM       = 7L;

  @TempDir
  Path tempDir;

  private Path          leaderPath;
  private Path          followerPath;
  private LocalDatabase leaderDb;
  private LocalDatabase followerDb;

  @BeforeEach
  void setUp() throws Exception {
    GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(0);
    leaderPath = tempDir.resolve("leader").resolve(DB);
    followerPath = tempDir.resolve("follower").resolve(DB);

    leaderDb = (LocalDatabase) new DatabaseFactory(leaderPath.toString()).create();
    final DocumentType type = leaderDb.getSchema().buildDocumentType().withName("Work").withTotalBuckets(1).create();
    type.createProperty("id", Type.INTEGER);
    leaderDb.getSchema().buildTypeIndex("Work", new String[] { "id" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(PAGE_SIZE).create();
    insert(0);
    final TypeIndex index = (TypeIndex) leaderDb.getSchema().getIndexByName(INDEX_NAME);
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
    // what the next compaction appends to the compacted file
    insert(ROUND);
    leaderDb.close();
    FileUtils.copyDirectory(leaderPath.toFile(), followerPath.toFile());
  }

  @AfterEach
  void tearDown() {
    try {
      if (leaderDb != null && leaderDb.isOpen())
        leaderDb.drop();
      if (followerDb != null && followerDb.isOpen())
        followerDb.drop();
    } finally {
      GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.reset();
    }
  }

  /** The pages written again are below the page count the compaction found when it started, and are shipped all the same. */
  @Test
  void theKilledLeaderLeadsAgain() throws Exception {
    leavePagesOfAKilledRound(leaderPath, 1);
    compactOnTheLeaderAndApplyOnTheFollower();
  }

  /** The pages the killed leader has must not survive the ones the new leader ships, also when they have a newer version. */
  @Test
  void theKilledLeaderComesBackAsAFollower() throws Exception {
    leavePagesOfAKilledRound(followerPath, 5);
    compactOnTheLeaderAndApplyOnTheFollower();
  }

  private void compactOnTheLeaderAndApplyOnTheFollower() throws Exception {
    leaderDb = (LocalDatabase) new DatabaseFactory(leaderPath.toString()).open();
    followerDb = (LocalDatabase) new DatabaseFactory(followerPath.toString()).open();

    final AtomicReference<ByteString> shipped = new AtomicReference<>();
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    broker.on("replicateSchema", args -> {
      @SuppressWarnings("unchecked")
      final ByteString payload = RaftLogEntryCodec.encodeSchemaEntry(DB, (String) args[1], (Map<Integer, String>) args[2],
          (Map<Integer, String>) args[3], (List<byte[]>) args[4], (List<Map<Integer, Integer>>) args[5]);
      shipped.set(payload);
      return null;
    });
    final ArcadeStateMachine leader = stateMachineOver(leaderDb);
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(leader).leader(true).currentTerm(TERM)
        .transactionBroker(broker);
    leader.setRaftHAServer(raft);
    new RaftReplicatedDatabase(TestServerHelper.unstartedServer(), leaderDb, raft);

    final TypeIndex leaderIndex = (TypeIndex) leaderDb.getSchema().getIndexByName(INDEX_NAME);
    assertThat(leaderIndex.scheduleCompaction()).isTrue();
    assertThat(leaderIndex.compact()).as("the compaction ran").isTrue();
    assertThat(shipped.get()).as("the compaction was shipped").isNotNull();

    final ArcadeStateMachine follower = stateMachineOver(followerDb);
    follower.applyTransaction(entry(follower, shipped.get(), 1)).join();
    assertThat(follower.isDatabaseDiverged(DB)).isFalse();

    assertHoldsEveryKey(leaderDb, "leader");
    assertHoldsEveryKey(followerDb, "follower");
  }

  private static void assertHoldsEveryKey(final LocalDatabase database, final String node) {
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(INDEX_NAME);
    final LSMTreeIndex bucketIndex = (LSMTreeIndex) index.getIndexesOnBuckets()[0];
    assertThat(bucketIndex.checkIntegrity()).as("problems on the %s", node).isEmpty();
    for (int i = 0; i < 2 * ROUND; i++)
      assertThat(index.get(new Object[] { i }).hasNext()).as("key %d on the %s", i, node).isTrue();
    assertThat(index.countEntries()).as("entries on the %s", node).isEqualTo(2L * ROUND);
  }

  /** Appends to the compacted file of a closed copy what a killed round leaves: a root page never written, then data pages. */
  private static void leavePagesOfAKilledRound(final Path path, final int version) throws IOException {
    final LocalDatabase database = (LocalDatabase) new DatabaseFactory(path.toString()).open();
    final LSMTreeIndex index = (LSMTreeIndex) ((TypeIndex) database.getSchema().getIndexByName(INDEX_NAME)).getIndexesOnBuckets()[0];
    final ComponentFile compacted = database.getFileManager().getFile(index.getMutableIndex().getSubIndex().getFileId());
    final String file = compacted.getFilePath();
    database.close();

    try (final RandomAccessFile raw = new RandomAccessFile(file, "rw")) {
      final long published = raw.length() / PAGE_SIZE;
      // fewer pages than the round has, so the next one is longer
      final int dataPages = 4;
      assertThat(published).isGreaterThan(dataPages + 1L);
      raw.seek(published * PAGE_SIZE);
      raw.write(new byte[PAGE_SIZE]);
      final byte[] page = new byte[PAGE_SIZE];
      for (int i = 1; i <= dataPages; i++) {
        raw.seek((long) i * PAGE_SIZE);
        raw.readFully(page);
        raw.seek((published + i) * PAGE_SIZE);
        raw.write(page);
        raw.seek((published + i) * PAGE_SIZE);
        raw.writeInt(version);
      }
    }
  }

  private void insert(final int from) {
    leaderDb.transaction(() -> {
      for (int i = from; i < from + ROUND; i++)
        leaderDb.newDocument("Work").set("id", i).save();
    });
  }

  private static TransactionContext entry(final ArcadeStateMachine stateMachine, final ByteString payload, final long index) {
    final LogEntryProto logEntry = LogEntryProto.newBuilder().setTerm(TERM).setIndex(index)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(payload).build()).build();
    return TransactionContext.newBuilder().setStateMachine(stateMachine).setLogEntry(logEntry).build();
  }

  private static ArcadeStateMachine stateMachineOver(final DatabaseInternal database) {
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
}
