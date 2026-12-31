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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The inline {@code TransactionContext} of {@code ExecuteCommand} and {@code StreamQuery} (the one that names no transaction id)
 * obeys a {@code commit} or a {@code rollback} that no {@code begin} came with: the call runs in a transaction of its own that ends
 * as the flag says. The statement used to run on its own and commit itself: a {@code rollback} stored what it ran, and a
 * {@code commit} answered INTERNAL "Transaction not begun" after the statement had been stored.
 */
public class GrpcInlineTransactionFlagsIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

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
    final Channel authenticated = ClientInterceptors.intercept(channel, new ClientInterceptor() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(final MethodDescriptor<ReqT, RespT> method,
          final CallOptions callOptions, final Channel next) {
        return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
          @Override
          public void start(final Listener<RespT> responseListener, final Metadata headers) {
            headers.put(USER_HEADER, "root");
            headers.put(PASSWORD_HEADER, DEFAULT_PASSWORD_FOR_TESTS);
            headers.put(DATABASE_HEADER, getDatabaseName());
            super.start(responseListener, headers);
          }
        };
      }
    });
    stub = ArcadeDbServiceGrpc.newBlockingStub(authenticated);
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private ExecuteCommandResponse cmd(final String sql) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCommand(sql).setReturnRows(true).build());
  }

  private long stored(final String type) {
    final ExecuteQueryResponse response = stub.executeQuery(
        ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setQuery("SELECT count(*) AS n FROM " + type).build());
    return response.getResults(0).getRecords(0).getPropertiesMap().get("n").getInt64Value();
  }

  /** The server's database itself, which answers whether any thread, a gRPC worker included, has a transaction open on it. */
  private LocalDatabase embeddedDatabase() {
    return (LocalDatabase) ((DatabaseInternal) getServerDatabase(0, getDatabaseName())).getEmbedded();
  }

  private ExecuteCommandResponse insert(final String type, final TransactionContext transaction) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName())
        .setCommand("INSERT INTO " + type + " SET n = 1").setTransaction(transaction).build());
  }

  @Test
  void aCommitWithoutABeginCommitsTheStatement() {
    final String type = "InlineCommit" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);

    final ExecuteCommandResponse response = insert(type, TransactionContext.newBuilder().setCommit(true).build());

    assertThat(response.getSuccess()).isTrue();
    assertThat(stored(type)).isEqualTo(1);
  }

  @Test
  void aRollbackWithoutABeginRollsTheStatementBack() {
    final String type = "InlineRollback" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);

    assertThat(insert(type, TransactionContext.newBuilder().setRollback(true).build()).getSuccess()).isTrue();
    assertThat(insert(type, TransactionContext.newBuilder().setBegin(true).setRollback(true).build()).getSuccess()).isTrue();

    assertThat(stored(type)).as("rows stored by statements that asked to be rolled back").isZero();

    insert(type, TransactionContext.newBuilder().setBegin(true).setCommit(true).build());
    assertThat(stored(type)).isEqualTo(1);
  }

  @Test
  void aStreamQueryWithACommitOrARollbackFlagEndsWithoutAnError() {
    final String type = "InlineStream" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);
    cmd("INSERT INTO " + type + " SET n = 1");

    for (final TransactionContext transaction : new TransactionContext[] { TransactionContext.newBuilder().setCommit(true).build(),
        TransactionContext.newBuilder().setRollback(true).build() }) {
      final Iterator<QueryResult> batches = stub.streamQuery(StreamQueryRequest.newBuilder().setDatabase(getDatabaseName())
          .setQuery("SELECT FROM " + type).setTransaction(transaction).build());
      int rows = 0;
      while (batches.hasNext())
        rows += batches.next().getRecordsCount();
      assertThat(rows).isEqualTo(1);
      // the call ended its own transaction before it completed the stream
      assertThat(embeddedDatabase().hasActiveTransactionOnAnyThread()).isFalse();
    }
  }

  /**
   * A COMMIT or ROLLBACK statement sent with only a commit or a rollback flag is still refused before anything runs, as it is
   * with no transaction message at all: the transaction is the call's own, which the statement would end alone.
   */
  @Test
  void aTransactionControlStatementWithOnlyAnEndFlagIsStillRefused() {
    for (final TransactionContext transaction : new TransactionContext[] { TransactionContext.newBuilder().setCommit(true).build(),
        TransactionContext.newBuilder().setRollback(true).build() })
      for (final String statement : new String[] { "COMMIT", "ROLLBACK" }) {
        final ExecuteCommandRequest request = ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCommand(statement)
            .setTransaction(transaction).build();
        assertThatThrownBy(() -> stub.executeCommand(request)).isInstanceOf(StatusRuntimeException.class)
            .hasMessageContaining("cannot run as a command of its own outside a transaction");
        assertThat(embeddedDatabase().hasActiveTransactionOnAnyThread()).isFalse();
      }
  }

  /**
   * A StreamQuery that fails after its inline transaction began rolls that transaction back, whatever flag came with it. With a
   * commit or a rollback flag the transaction used to stay open on the pooled gRPC worker thread until that thread served another
   * call on the database: an open transaction nobody owns, which also keeps the server from closing an idle database.
   */
  @Test
  void aFailedStreamQueryLeavesNoTransactionBehind() {
    final String type = "InlineStreamFailure" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);

    final TransactionContext[] transactions = { TransactionContext.newBuilder().setCommit(true).build(),
        TransactionContext.newBuilder().setRollback(true).build(),
        TransactionContext.newBuilder().setBegin(true).setCommit(true).build(),
        TransactionContext.newBuilder().setBegin(true).setRollback(true).build(),
        TransactionContext.newBuilder().setBegin(true).build() };

    final LocalDatabase database = embeddedDatabase();

    for (final TransactionContext transaction : transactions) {
      final Iterator<QueryResult> batches = stub.streamQuery(StreamQueryRequest.newBuilder().setDatabase(getDatabaseName())
          .setQuery("SELECT FROM " + type + "Missing").setTransaction(transaction).build());
      assertThatThrownBy(batches::hasNext).isInstanceOf(StatusRuntimeException.class);

      // the worker thread rolls back before it answers, so the failure is only received once the transaction is gone
      assertThat(database.hasActiveTransactionOnAnyThread()).as("a transaction left open by a failed StreamQuery with %s",
          transaction.toString().replace('\n', ' ')).isFalse();

      // the next statement runs, and commits, in a transaction of its own
      cmd("INSERT INTO " + type + " SET n = 1");
    }

    assertThat(stored(type)).isEqualTo(transactions.length);
  }
}
