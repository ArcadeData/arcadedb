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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.Bucket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15487: the weekly chaos run stopped the leader gracefully and found its {@code count(*)} one record above the
 * records its pages hold, on identical data. {@code RaftHAServer.prepareForShutdown()} raises the shutdown flag first and
 * then hands the leadership off while Raft keeps running, so a commit in flight is acknowledged by the new leader and left
 * unclaimed (#8781) while this node's apply thread is still alive and applies the entry from its WAL bytes. The committing
 * thread took the flag for a stopped apply and published the same pages on its own; the two folded the record delta twice
 * when they interleaved, and the clean close persisted the over-count.
 * <p>
 * Driven against a REAL {@link LocalDatabase} and a real transaction, with the Raft server and its broker played by fakes:
 * what is under test is which thread writes the pages and folds the counter. The apply thread is played by the test, which
 * applies the entry the broker received exactly as the state machine applies an unclaimed one.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ShutdownCommitLeavesPagesToTheApplyThreadTest {
  private static final String TYPE = "Op15487";

  @TempDir
  Path tempDir;

  private LocalDatabase             proxied;
  private FakeRaftHAServer          raftServer;
  private FakeRaftTransactionBroker broker;
  private RaftReplicatedDatabase    database;

  @BeforeEach
  void setUp() {
    // Schema and property names first: afterwards a DDL or the dictionary's own commit of a new name would take the Raft path
    proxied = (LocalDatabase) new DatabaseFactory(tempDir.resolve("issue15487").toString()).create();
    proxied.getSchema().createDocumentType(TYPE, 1);
    proxied.transaction(() -> proxied.newDocument(TYPE).set("id", 0).save());

    broker = new FakeRaftTransactionBroker();
    // The cluster acknowledged the entry at index 7, after an apply that was not this node's: nobody claims the registration
    broker.returns("replicateTransaction", 7L);
    raftServer = FakeRaftHAServer.detached().leader(true).transactionBroker(broker);
    raftServer.quorumTimeout(1_000L);
    raftServer.txPreparedAtCapable(false);
    raftServer.shutdownRequested(true);

    database = new RaftReplicatedDatabase(null, proxied, raftServer);

    // The counter is known, as on a node that has been serving count(*): a fold moves it
    assertThat(cachedCount()).isEqualTo(1L);
  }

  @AfterEach
  void tearDown() {
    if (proxied != null && proxied.isOpen()) {
      proxied.rollbackAllNested();
      proxied.drop();
    }
  }

  /**
   * The state machine is alive while the shutdown is only requested: it applies the entry, so the committing thread waits for
   * it and publishes nothing. One fold, by the apply, and {@code count(*)} agrees with the scan.
   */
  // Regression for #15487: COUNT_DRIFT on the leader stopped by the chaos run
  @Test
  void aCommitDuringARequestedShutdownLeavesThePagesToTheLiveApplyThread() {
    raftServer.stateMachine(new ArcadeStateMachine());

    commitOneRecord();

    assertThat(raftServer.calls("waitForAppliedIndex")).as("the committing thread waits for the apply, like a replica")
        .hasSize(1);
    assertThat(scannedCount()).as("the committing thread published no page: the live apply thread does").isEqualTo(1L);
    assertThat(cachedCount()).as("and folded nothing").isEqualTo(1L);

    applyTheEntryAsTheApplyThreadDoes();

    assertThat(scannedCount()).isEqualTo(2L);
    assertThat(cachedCount()).as("count(*) must agree with the records the pages hold").isEqualTo(scannedCount());
  }

  /** Once the shutdown closed the state machine no apply runs any more in this process, so the committing thread publishes. */
  // Regression for #15487: COUNT_DRIFT on the leader stopped by the chaos run
  @Test
  void aCommitAfterTheShutdownClosedTheStateMachinePublishesOnTheCommittingThread() {
    raftServer.stateMachine(new FakeArcadeStateMachine().closed(true));

    commitOneRecord();

    assertThat(raftServer.calls("waitForAppliedIndex")).isEmpty();
    assertThat(scannedCount()).isEqualTo(2L);
    assertThat(cachedCount()).isEqualTo(scannedCount());

    // The replay of the entry on restart finds its pages at their version and folds nothing more
    applyTheEntryAsTheApplyThreadDoes();

    assertThat(cachedCount()).isEqualTo(scannedCount()).isEqualTo(2L);
  }

  private void commitOneRecord() {
    database.begin();
    proxied.newDocument(TYPE).set("id", 1).save();
    database.commit();
    assertThat(proxied.isTransactionActive()).isFalse();
  }

  /** What the state machine does with an entry nobody claimed: applies it from the WAL bytes the leader shipped. */
  @SuppressWarnings("unchecked")
  private void applyTheEntryAsTheApplyThreadDoes() {
    final List<List<Object>> calls = broker.calls("replicateTransaction");
    assertThat(calls).hasSize(1);
    final byte[] walData = (byte[]) calls.getFirst().get(1);
    final Map<Integer, Integer> bucketDeltas = (Map<Integer, Integer>) calls.getFirst().get(2);
    proxied.getTransactionManager().applyChanges(CommittedEntryDecoding.deserializeWalTransaction(walData), bucketDeltas, false);
  }

  /** The counter {@code count(*)} answers from. */
  private long cachedCount() {
    return proxied.countType(TYPE, false);
  }

  /** The records the pages hold, by a scan. */
  private long scannedCount() {
    final Bucket bucket = proxied.getSchema().getType(TYPE).getBuckets(false).getFirst();
    final long[] count = { 0 };
    bucket.scan((rid, view) -> {
      count[0]++;
      return true;
    }, null);
    return count[0];
  }
}
