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
package com.arcadedb.server.grpc;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.query.sql.executor.ResultSet;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14734: {@code validate_only} ("dry-run (no commit)") skipped every row after the key-column check, so a dry run reported
 * rows the real load refuses (a duplicated key, a value that does not convert, a missing mandatory property) as clean. The dry run
 * now applies the rows and rolls them back: it reports the failures of the real load and stores nothing, and inside a client
 * transaction it leaves what the client wrote before as it was.
 */
class Issue14734ValidateOnlyIT extends BaseGrpcServerTest {
  private static final String TYPE = "Issue14734Row";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub         asyncStub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setUp() {
    command("CREATE DOCUMENT TYPE " + TYPE);
    command("CREATE PROPERTY " + TYPE + ".k STRING");
    command("CREATE PROPERTY " + TYPE + ".n INTEGER");
    command("CREATE PROPERTY " + TYPE + ".m STRING (mandatory true)");
    command("CREATE INDEX ON " + TYPE + " (k) UNIQUE");
    command("INSERT INTO " + TYPE + " SET k = 'pre', n = 0, m = 'x'");
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final var authenticated = ClientInterceptors.intercept(channel,
        new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName()));
    stub = ArcadeDbServiceGrpc.newBlockingStub(authenticated);
    asyncStub = ArcadeDbServiceGrpc.newStub(authenticated);
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void bulkInsertDryRunReportsTheFailuresOfTheRealLoad() {
    for (final InsertOptions.TransactionMode mode : List.of(InsertOptions.TransactionMode.NONE, InsertOptions.TransactionMode.PER_ROW,
        InsertOptions.TransactionMode.PER_REQUEST)) {
      final InsertSummary dryRun = bulkInsert(options(mode, true), null);
      assertThat(dryRun.getReceived()).as(mode.name()).isEqualTo(5);
      assertThat(dryRun.getInserted()).as(mode.name()).isZero();
      assertThat(dryRun.getFailed()).as(mode.name()).isEqualTo(4);
      assertThat(failedRows(dryRun)).as(mode.name()).containsExactly(1L, 2L, 3L, 4L);
      assertThat(storedKeys()).as(mode.name()).containsExactly("pre");
    }

    // the real load refuses the same rows
    final InsertSummary load = bulkInsert(options(InsertOptions.TransactionMode.NONE, false), null);
    assertThat(load.getInserted()).isEqualTo(1);
    assertThat(failedRows(load)).containsExactly(1L, 2L, 3L, 4L);
    assertThat(storedKeys()).containsExactlyInAnyOrder("pre", "ok");
  }

  @Test
  void insertStreamDryRunReportsTheFailuresOfTheRealLoad() throws InterruptedException {
    final InsertSummary dryRun = insertStream(options(InsertOptions.TransactionMode.PER_STREAM, true));
    assertThat(dryRun.getInserted()).isZero();
    assertThat(dryRun.getFailed()).isEqualTo(4);
    // the index of a row within its chunk: 'pre' in the first, the rest in the second, where 'ok' is the key the first chunk took
    assertThat(failedRows(dryRun)).containsExactly(1L, 0L, 1L, 2L);
    assertThat(storedKeys()).containsExactly("pre");
  }

  @Test
  void aDryRunInAClientTransactionKeepsWhatTheClientWroteBefore() {
    final String transactionId = stub.beginTransaction(BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).build()).getTransactionId();
    final TransactionContext transaction = TransactionContext.newBuilder().setTransactionId(transactionId).build();
    stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setTransaction(transaction).setCommand("INSERT INTO " + TYPE + " SET k = 'mine', n = 1, m = 'x'").build());

    final InsertSummary dryRun = bulkInsert(options(InsertOptions.TransactionMode.PER_REQUEST, true), transaction);
    assertThat(dryRun.getInserted()).isZero();
    assertThat(failedRows(dryRun)).containsExactly(1L, 2L, 3L, 4L);

    assertThat(stub.commitTransaction(CommitTransactionRequest.newBuilder().setTransaction(transaction).setCredentials(credentials())
        .build()).getSuccess()).isTrue();
    assertThat(storedKeys()).containsExactlyInAnyOrder("pre", "mine");
  }

  /** A good row, then a key held by a stored record, a key the dry run itself took, a number that is not one, no mandatory value. */
  private static List<GrpcRecord> rows() {
    return List.of(row("ok", int64(1), "y"), row("pre", int64(2), "y"), row("ok", int64(3), "y"), row("bad", string("abc"), "y"),
        row("nomand", int64(4), null));
  }

  private static GrpcRecord row(final String k, final GrpcValue n, final String m) {
    final GrpcRecord.Builder row = GrpcRecord.newBuilder().putProperties("k", string(k)).putProperties("n", n);
    if (m != null)
      row.putProperties("m", string(m));
    return row.build();
  }

  private InsertSummary bulkInsert(final InsertOptions options, final TransactionContext transaction) {
    final BulkInsertRequest.Builder request = BulkInsertRequest.newBuilder().setOptions(options).addAllRows(rows());
    if (transaction != null)
      request.setTransaction(transaction).setCredentials(credentials());
    return stub.bulkInsert(request.build());
  }

  private InsertSummary insertStream(final InsertOptions options) throws InterruptedException {
    final CountDownLatch done = new CountDownLatch(1);
    final AtomicReference<InsertSummary> summary = new AtomicReference<>();
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final StreamObserver<InsertChunk> request = asyncStub.insertStream(new StreamObserver<>() {
      @Override
      public void onNext(final InsertSummary value) {
        summary.set(value);
      }

      @Override
      public void onError(final Throwable t) {
        error.set(t);
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    });
    // the rows in two chunks: the dry run spans them as the real load does
    final List<GrpcRecord> rows = rows();
    request.onNext(InsertChunk.newBuilder().setSessionId("issue-14734").setChunkSeq(1).setOptions(options).addAllRows(rows.subList(0, 2))
        .build());
    request.onNext(InsertChunk.newBuilder().setSessionId("issue-14734").setChunkSeq(2).setOptions(options)
        .addAllRows(rows.subList(2, rows.size())).setLast(true).build());
    request.onCompleted();

    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    assertThat(error.get()).isNull();
    return summary.get();
  }

  private InsertOptions options(final InsertOptions.TransactionMode mode, final boolean validateOnly) {
    return InsertOptions.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setTargetClass(TYPE)
        .setTransactionMode(mode).setValidateOnly(validateOnly).build();
  }

  private static List<Long> failedRows(final InsertSummary summary) {
    return summary.getErrorsList().stream().map(InsertError::getRowIndex).toList();
  }

  private List<String> storedKeys() {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "SELECT k FROM " + TYPE)) {
      return rs.stream().map(r -> r.<String>getProperty("k")).toList();
    }
  }

  private void command(final String sql) {
    getServerDatabase(0, getDatabaseName()).command("sql", sql);
  }

  private static GrpcValue string(final String value) {
    return GrpcValue.newBuilder().setStringValue(value).build();
  }

  private static GrpcValue int64(final long value) {
    return GrpcValue.newBuilder().setInt64Value(value).build();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }
}
