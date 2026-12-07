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
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Regression tests for issue #13940: a {@code TransactionContext} whose {@code transaction_id} is blank means "no external
 * transaction" on every transaction-scoped RPC, but ExecuteQuery refused it as an unknown or expired transaction with an
 * empty id. A request that sets the context only for its database, or for its flags, runs as if it carried no context; a
 * non-blank id the server does not know is still refused.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GrpcExecuteQueryBlankTransactionIssue13940IT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password",
      Metadata.ASCII_STRING_MARSHALLER);
  private static final String               TYPE            = "Marker13940";
  private static final String               QUERY           = "SELECT count(*) AS total FROM " + TYPE;

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setup() {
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
            super.start(responseListener, headers);
          }
        };
      }
    });
    stub = ArcadeDbServiceGrpc.newBlockingStub(authenticated);

    getServer(0).getDatabaseForOperator(getDatabaseName()).command("sql", "CREATE VERTEX TYPE " + TYPE + " IF NOT EXISTS");
    getServer(0).getDatabaseForOperator(getDatabaseName()).command("sql", "INSERT INTO " + TYPE + " SET x = 1");
  }

  @AfterEach
  void teardown() throws InterruptedException {
    channel.shutdownNow();
    channel.awaitTermination(5, TimeUnit.SECONDS);
    getServer(0).getDatabaseForOperator(getDatabaseName()).command("sql", "DROP TYPE " + TYPE + " IF EXISTS UNSAFE");
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private ExecuteQueryResponse query(final TransactionContext transaction) {
    final ExecuteQueryRequest.Builder request = ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).setQuery(QUERY);
    if (transaction != null)
      request.setTransaction(transaction);
    return stub.executeQuery(request.build());
  }

  private ExecuteCommandResponse command(final TransactionContext transaction) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setCommand(QUERY).setTransaction(transaction).build());
  }

  private static long total(final ExecuteQueryResponse response) {
    assertThat(response.getResultsCount()).isEqualTo(1);
    assertThat(response.getResults(0).getRecordsCount()).isEqualTo(1);
    return response.getResults(0).getRecords(0).getPropertiesMap().get("total").getInt64Value();
  }

  @Test
  void queryWithContextOfDatabaseOnlyRunsAsWithNoContext() {
    final TransactionContext databaseOnly = TransactionContext.newBuilder().setDatabase(getDatabaseName()).build();

    // The control of the report: ExecuteCommand runs the statement with the same context
    assertThat(command(databaseOnly).getSuccess()).isTrue();

    assertThat(total(query(databaseOnly))).isEqualTo(1L);
    assertThat(total(query(null))).isEqualTo(1L);
  }

  @Test
  void queryWithContextOfFlagsAndNoIdRunsAsWithNoContext() {
    assertThat(total(query(TransactionContext.newBuilder().setBegin(true).build()))).isEqualTo(1L);
    assertThat(total(query(TransactionContext.newBuilder().setCommit(true).build()))).isEqualTo(1L);
    assertThat(total(query(TransactionContext.newBuilder().setReadOnly(true).setTimeoutMs(30_000L).build()))).isEqualTo(1L);
    assertThat(total(query(TransactionContext.getDefaultInstance()))).isEqualTo(1L);
  }

  @Test
  void queryWithContextOfDatabaseOnlyAndNoRequestDatabaseIsRefusedAsWithNoContext() {
    // The context names the database, the request does not: no RPC reads the database from the context, so the query is
    // refused as the same request with no context is, and as ExecuteCommand refuses it - not as an unknown transaction
    final TransactionContext databaseOnly = TransactionContext.newBuilder().setDatabase(getDatabaseName()).build();
    final ExecuteQueryRequest.Builder noDatabase = ExecuteQueryRequest.newBuilder().setCredentials(credentials()).setQuery(QUERY);

    final StatusRuntimeException withContext = catchThrowableOfType(StatusRuntimeException.class,
        () -> stub.executeQuery(noDatabase.clone().setTransaction(databaseOnly).build()));
    final StatusRuntimeException withoutContext = catchThrowableOfType(StatusRuntimeException.class,
        () -> stub.executeQuery(noDatabase.clone().build()));
    final StatusRuntimeException commandWithContext = catchThrowableOfType(StatusRuntimeException.class,
        () -> stub.executeCommand(ExecuteCommandRequest.newBuilder().setCredentials(credentials()).setCommand(QUERY)
            .setTransaction(databaseOnly).build()));

    assertThat(withoutContext).isNotNull();
    assertThat(withoutContext.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(withContext).isNotNull();
    assertThat(withContext.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(withContext.getStatus().getDescription()).isEqualTo(withoutContext.getStatus().getDescription());
    assertThat(commandWithContext).isNotNull();
    assertThat(commandWithContext.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void queryWithUnknownIdIsStillRefused() {
    final StatusRuntimeException refused = catchThrowableOfType(StatusRuntimeException.class,
        () -> query(TransactionContext.newBuilder().setTransactionId("no-such-tx").setDatabase(getDatabaseName()).build()));

    assertThat(refused).isNotNull();
    assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
    assertThat(refused.getStatus().getDescription()).contains("Unknown or expired transaction id: no-such-tx");
  }

  @Test
  void queryInsideTransactionStillSeesItsPendingChanges() {
    final String txId = stub.beginTransaction(
        BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build())
        .getTransactionId();
    try {
      final TransactionContext inside = TransactionContext.newBuilder().setTransactionId(txId).setDatabase(getDatabaseName())
          .build();
      stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
          .setCommand("INSERT INTO " + TYPE + " SET x = 2").setTransaction(inside).build());

      // Seen by the transaction that wrote it, not yet by a call outside it
      assertThat(total(query(inside))).isEqualTo(2L);
      assertThat(total(query(TransactionContext.newBuilder().setDatabase(getDatabaseName()).build()))).isEqualTo(1L);
    } finally {
      stub.rollbackTransaction(RollbackTransactionRequest.newBuilder()
          .setTransaction(TransactionContext.newBuilder().setTransactionId(txId).setDatabase(getDatabaseName()).build())
          .setCredentials(credentials()).build());
    }
  }
}
