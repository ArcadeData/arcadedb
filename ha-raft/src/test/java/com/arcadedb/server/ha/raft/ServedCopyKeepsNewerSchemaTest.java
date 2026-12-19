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

import com.sun.net.httpserver.HttpServer;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for issue #14422: a schema entry or a configuration entry the installed copy already carries must not be applied
 * over it, whatever else this node has in flight. A schema document is written whole: applying an entry older than the copy rolls
 * its schema back, and a type created in between disappears from the schema while its files are there. The skip of issue #8579
 * was switched off by ANY pending local commit of this node, for every entry type, on the argument that applying again can only
 * redo what the copy carries. That holds for a transaction, whose apply is also what claims a pending local commit, and not for
 * a schema document or a configuration, which claim nothing.
 */
class ServedCopyKeepsNewerSchemaTest {
  private static final String DB = "chaos";

  private HttpServer httpServer;
  private int        port;

  @TempDir
  Path tempDir;

  @BeforeEach
  void startServer() throws IOException {
    httpServer = HttpServer.create(new InetSocketAddress(0), 0);
    port = httpServer.getAddress().getPort();
    httpServer.createContext("/api/v1/ha/snapshot/" + DB, exchange -> {
      final byte[] zip = zipWith("data.dat", "applied-40");
      exchange.getResponseHeaders().add(SnapshotManager.APPLIED_INDEX_HEADER, "40");
      exchange.sendResponseHeaders(200, zip.length);
      exchange.getResponseBody().write(zip);
      exchange.close();
    });
    httpServer.start();
  }

  @AfterEach
  void stopServer() {
    if (httpServer != null)
      httpServer.stop(0);
  }

  @Test
  void aSchemaEntryTheServedCopyCarriesIsNotAppliedWhileALocalCommitIsPending() throws Exception {
    final ArcadeStateMachine sm = installedCopyWithAPendingLocalCommit();

    final CompletableFuture<Message> carried = sm.applyTransaction(schemaEntry(sm, 30L));

    assertThat(carried.isCompletedExceptionally()).as("an older schema document must not be written over the installed copy").isFalse();
    assertThat(sm.readAppliedIndexCounter()).as("the entry still advances the applied position").isEqualTo(30L);
    assertThat(sm.pendingLocalCommits()).as("a schema entry claims no local commit: the pending one is left alone").isEqualTo(1);
  }

  // The copy carries the schema change, so the history the leader judges a transaction's prepared-at index against (#8686) and a
  // replica re-bases a transaction with (#10067) must count it, as it did when the entry was applied while a commit was pending
  @Test
  void aSchemaEntryTheServedCopyCarriesIsStillRecordedAsASchemaChange() throws Exception {
    final ArcadeStateMachine sm = installedCopyWithAPendingLocalCommit();
    assertThat(sm.lastSchemaChangeIndexOf(DB)).isEqualTo(-1L);

    assertThat(sm.applyTransaction(schemaEntry(sm, 30L)).isCompletedExceptionally()).isFalse();

    assertThat(sm.lastSchemaChangeIndexOf(DB)).as("the schema change the copy carries is recorded at its index").isEqualTo(30L);
    assertThat(sm.schemaChangesAppliedBetween(DB, 29L, 30L)).isEqualTo(1);
  }

  @Test
  void aConfigurationEntryTheServedCopyCarriesIsNotRecordedAsASchemaChange() throws Exception {
    final ArcadeStateMachine sm = installedCopyWithAPendingLocalCommit();

    assertThat(sm.applyTransaction(configurationEntry(sm, 30L)).isCompletedExceptionally()).isFalse();

    assertThat(sm.lastSchemaChangeIndexOf(DB)).as("a configuration entry changes no schema").isEqualTo(-1L);
  }

  @Test
  void aConfigurationEntryTheServedCopyCarriesIsNotAppliedWhileALocalCommitIsPending() throws Exception {
    final ArcadeStateMachine sm = installedCopyWithAPendingLocalCommit();

    final CompletableFuture<Message> carried = sm.applyTransaction(configurationEntry(sm, 30L));

    assertThat(carried.isCompletedExceptionally()).as("an older configuration must not be written over the installed copy").isFalse();
    assertThat(sm.readAppliedIndexCounter()).as("the entry still advances the applied position").isEqualTo(30L);
    assertThat(sm.pendingLocalCommits()).as("a configuration entry claims no local commit: the pending one is left alone").isEqualTo(1);
  }

  @Test
  void aTransactionEntryIsStillAppliedWhileALocalCommitIsPending() throws Exception {
    final ArcadeStateMachine sm = installedCopyWithAPendingLocalCommit();

    // The empty payload is refused by the transaction apply, and the failure is raised by applyWithRetry only for an entry that
    // reached the apply of its database: it names the index, so a failure from anywhere else cannot satisfy this
    assertThat(failureOf(sm.applyTransaction(txEntry(sm, 30L))))
        .as("a transaction entry below the served index must still reach the apply while a commit is pending, "
            + "which is what claims it and releases the page-version reservations")
        .isInstanceOf(ReplicationException.class).hasMessageContaining("Apply error on database '" + DB + "' at index 30");
  }

  /** The state machine of a node that installed the leader's copy served at index 40 while a commit of another database is pending. */
  private ArcadeStateMachine installedCopyWithAPendingLocalCommit() throws IOException {
    final ArcadeStateMachine sm = new ArcadeStateMachine();
    sm.runUnderInstallGate(DB, this::downloadFromLeader);
    // A transaction this node originated for ANOTHER database, whose entry the apply thread has not reached yet
    assertThat(sm.registerLocalCommit(new LocalCommit("other", 1L, null, null, new byte[0]))).isTrue();
    assertThat(sm.pendingLocalCommits()).isEqualTo(1);
    return sm;
  }

  private static Throwable failureOf(final CompletableFuture<Message> applied) {
    assertThat(applied.isCompletedExceptionally()).as("the entry must fail in the apply of this database-less harness").isTrue();
    return applied.handle((message, failure) -> failure).join();
  }

  private void downloadFromLeader() throws IOException {
    final Path snapshotDir = tempDir.resolve(".snapshot-" + System.nanoTime());
    Files.createDirectories(snapshotDir);
    SnapshotInstaller.downloadWithRetry(DB, snapshotDir, "localhost:" + port, null, 1, 10);
  }

  private static TransactionContext txEntry(final ArcadeStateMachine sm, final long index) {
    return entry(sm, RaftLogEntryCodec.encodeTxEntry(DB, new byte[0], Collections.emptyMap()), index);
  }

  private static TransactionContext schemaEntry(final ArcadeStateMachine sm, final long index) {
    return entry(sm, RaftLogEntryCodec.encodeSchemaEntry(DB, "{}", Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyList(), Collections.emptyList()), index);
  }

  private static TransactionContext configurationEntry(final ArcadeStateMachine sm, final long index) {
    return entry(sm, RaftLogEntryCodec.encodeDatabaseConfigurationEntry(DB, "{\"configuration\":{}}"), index);
  }

  private static TransactionContext entry(final ArcadeStateMachine sm, final ByteString payload, final long index) {
    final LogEntryProto logEntry = LogEntryProto.newBuilder().setTerm(3L).setIndex(index)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(payload).build()).build();
    return TransactionContext.newBuilder().setStateMachine(sm).setLogEntry(logEntry).build();
  }

  private static byte[] zipWith(final String name, final String content) throws IOException {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (final ZipOutputStream zip = new ZipOutputStream(baos)) {
      zip.putNextEntry(new ZipEntry(name));
      zip.write(content.getBytes(StandardCharsets.UTF_8));
      zip.closeEntry();
    }
    return baos.toByteArray();
  }
}
