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
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.HAReadConsistency;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// Regression: #14725
/**
 * Issue #14725: while the gRPC listener of a node answers before its HA plugin has wrapped the databases, a call that needs the
 * Raft log to be answered correctly must be refused with a retryable {@code UNAVAILABLE} instead of being served from the plain
 * instance, which holds what the crash recovery left on disk and misses the acknowledged writes the log has not replayed yet.
 * HTTP refuses the same reads with a 503 (issue #14419); gRPC applied the call's consistency to the replicated database only,
 * so on the plain one the call was served as if it had asked for EVENTUAL.
 * <p>
 * The window is entered the way the HA plugin enters it, as the HTTP twin of this test does: {@code setDatabaseWrapper} installs
 * the wrapper, and the databases opened before it stay plain until {@code rewrapDatabases}. The wrapper is the identity, so the
 * database stays a plain instance after the rewrap too: what is under test is the gate and the lifetime of the window.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class HaWrapperPendingReadsGrpcTest extends BaseGrpcServerTest {
  private static final String CONSISTENCY = "x-arcadedb-read-consistency";
  private static final String READ_AFTER  = "x-arcadedb-read-after";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    stub = ArcadeDbServiceGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(
        headers("x-arcade-user", "root", "x-arcade-password", DEFAULT_PASSWORD_FOR_TESTS, "x-arcade-database", getDatabaseName())));
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    // The window is a state of the server, and the next test of the class may reuse it
    getServer(0).setDatabaseWrapper(null);
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void nothingIsRefusedWhileNoWrapperIsPending() {
    assertThat(getServer(0).isAwaitingHAWrapper()).isFalse();

    assertThatCode(() -> query(CONSISTENCY, "linearizable")).doesNotThrowAnyException();
    assertThatCode(() -> query(CONSISTENCY, "read_your_writes", READ_AFTER, "5")).doesNotThrowAnyException();
    assertThatCode(() -> query()).doesNotThrowAnyException();
  }

  @Test
  void aReadThatNeedsTheRaftLogIsRefusedUntilTheDatabasesAreRewrapped() {
    final ArcadeDBServer server = getServer(0);
    server.setDatabaseWrapper(db -> db);
    assertThat(server.isAwaitingHAWrapper()).isTrue();

    assertRefused(() -> query(CONSISTENCY, "linearizable"));
    assertRefused(() -> query(CONSISTENCY, "LINEARIZABLE"));
    assertRefused(() -> query(CONSISTENCY, "read_your_writes", READ_AFTER, "5"));
    // The default of the server is READ_YOUR_WRITES
    assertRefused(() -> query(READ_AFTER, "5"));

    // What promises nothing about recency is served from the plain instance, as before
    assertThatCode(() -> query(CONSISTENCY, "eventual")).as("EVENTUAL").doesNotThrowAnyException();
    assertThatCode(() -> query(CONSISTENCY, "eventual", READ_AFTER, "5")).as("EVENTUAL ignores the bookmark").doesNotThrowAnyException();
    assertThatCode(() -> query(CONSISTENCY, "read_your_writes")).as("READ_YOUR_WRITES, no bookmark").doesNotThrowAnyException();
    assertThatCode(() -> query()).as("no header, the default").doesNotThrowAnyException();

    server.rewrapDatabases();
    assertThat(server.isAwaitingHAWrapper()).isFalse();

    assertThatCode(() -> query(CONSISTENCY, "linearizable")).as("once every database is wrapped").doesNotThrowAnyException();
    assertThatCode(() -> query(READ_AFTER, "5")).as("a bookmark once every database is wrapped").doesNotThrowAnyException();
  }

  /** Every RPC resolves its database the same way: a command, a stream and the begin of a transaction are refused as a query is. */
  @Test
  void everyKindOfCallIsRefused() {
    getServer(0).setDatabaseWrapper(db -> db);

    assertRefused(() -> with(CONSISTENCY, "linearizable").executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName()).setCredentials(credentials()).setLanguage("sql").setCommand("SELECT 1").build()));
    assertRefused(() -> with(CONSISTENCY, "linearizable").streamQuery(StreamQueryRequest.newBuilder()
        .setDatabase(getDatabaseName()).setCredentials(credentials()).setQuery("SELECT 1").build()).forEachRemaining(r -> {
    }));
    assertRefused(() -> with(CONSISTENCY, "linearizable").beginTransaction(BeginTransactionRequest.newBuilder()
        .setDatabase(getDatabaseName()).setCredentials(credentials()).build()));
  }

  /**
   * A cluster configured with {@code arcadedb.ha.readConsistency=linearizable} reads LINEARIZABLE with no header at all. The
   * setting is SCOPE.SERVER, so an operator puts it in the configuration of the server; the configuration of a database, which
   * gRPC used to read it from, never holds it.
   */
  @Test
  void aLinearizableServerDefaultIsRefusedWithNoHeader() {
    final ArcadeDBServer server = getServer(0);
    server.getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, "linearizable");
    try {
      server.setDatabaseWrapper(db -> db);

      assertRefused(() -> query());
      assertThatCode(() -> query(CONSISTENCY, "eventual")).as("an explicit EVENTUAL overrides the default").doesNotThrowAnyException();

      server.rewrapDatabases();

      assertThatCode(() -> query()).doesNotThrowAnyException();
    } finally {
      server.getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY,
          GlobalConfiguration.HA_READ_CONSISTENCY.getDefValue());
    }
  }

  /**
   * A transaction begun in the window holds the plain database until the HA plugin wraps it: a statement of it that needs the
   * Raft log is refused meanwhile, and the refusal leaves the transaction as it was, because nothing of the statement ran. Once
   * every database is wrapped its statements run through the wrapper, and are served.
   */
  @Test
  void aStatementOfATransactionBegunInTheWindowIsRefusedAndTheTransactionGoesOn() {
    final ArcadeDBServer server = getServer(0);
    server.setDatabaseWrapper(db -> db);

    final TransactionContext tx = begin();

    assertRefused(() -> query(tx, CONSISTENCY, "linearizable"));
    assertRefused(() -> query(tx, READ_AFTER, "5"));
    assertThatCode(() -> query(tx, CONSISTENCY, "eventual")).as("the transaction is still open").doesNotThrowAnyException();
    assertThatCode(() -> query(tx)).doesNotThrowAnyException();

    server.rewrapDatabases();

    assertThatCode(() -> query(tx, CONSISTENCY, "linearizable")).as("once every database is wrapped").doesNotThrowAnyException();
    assertThat(stub.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getRolledBack()).isTrue();
  }

  // --- helpers ---

  /**
   * The refusal is {@code UNAVAILABLE}, as HTTP answers 503, and names a {@link NeedRetryException}: without the trailer the
   * client cannot tell it from a lost connection, and with the type alone the status would be the {@code ABORTED} of a conflict.
   */
  private static void assertRefused(final ThrowingCallable call) {
    assertThatThrownBy(call).isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
      assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
      assertThat(e.getStatus().getDescription()).contains(HAReadConsistency.STARTING_REFUSAL);
      assertThat(e.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).isEqualTo(NeedRetryException.class.getName());
    });
  }

  private void query(final String... headers) {
    query(null, headers);
  }

  private void query(final TransactionContext tx, final String... headers) {
    final ExecuteQueryRequest.Builder request = ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).setQuery("SELECT 1");
    if (tx != null)
      request.setTransaction(tx);
    with(headers).executeQuery(request.build());
  }

  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub with(final String... headers) {
    return headers.length == 0 ? stub : stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers(headers)));
  }

  private static Metadata headers(final String... namesAndValues) {
    final Metadata metadata = new Metadata();
    for (int i = 0; i < namesAndValues.length; i += 2)
      metadata.put(Metadata.Key.of(namesAndValues[i], Metadata.ASCII_STRING_MARSHALLER), namesAndValues[i + 1]);
    return metadata;
  }

  private TransactionContext begin() {
    final String txId = stub.beginTransaction(BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).build()).getTransactionId();
    return TransactionContext.newBuilder().setTransactionId(txId).setDatabase(getDatabaseName()).build();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }
}
