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
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * {@code BulkInsertRequest.database} and {@code Start.database} name the database of the call, as {@code InsertChunk.database} does
 * for InsertStream. They were ignored: only {@code InsertOptions.database} was read, and a call that set the documented field alone
 * was refused with "Invalid database name: name is required".
 */
public class GrpcInsertDatabaseFieldIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  /** A name no database of the server has: a call that opened it would fail, so a call that succeeds did not. */
  private static final String NO_SUCH_DATABASE = "NoSuchDatabase14284";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub         asyncStub;

  /** What the session answered: its messages in order, then how the call ended. */
  private static final class Outcome {
    final List<InsertResponse> responses = new CopyOnWriteArrayList<>();
    final AtomicReference<Throwable> error = new AtomicReference<>();

    InsertSummary summary() {
      return responses.stream().filter(InsertResponse::hasCommitted).findFirst().orElseThrow().getCommitted().getSummary();
    }
  }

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
    asyncStub = ArcadeDbServiceGrpc.newStub(authenticated);
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private void cmd(final String sql) {
    stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCommand(sql).build());
  }

  private long stored(final String typeName) {
    final ExecuteQueryResponse response = stub.executeQuery(
        ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setQuery("SELECT count(*) AS n FROM " + typeName).build());
    return response.getResults(0).getRecords(0).getPropertiesMap().get("n").getInt64Value();
  }

  private String beginTransaction() {
    return stub.beginTransaction(BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).build()).getTransactionId();
  }

  private void rollback(final String txId) {
    stub.rollbackTransaction(
        RollbackTransactionRequest.newBuilder().setTransaction(TransactionContext.newBuilder().setTransactionId(txId)).build());
  }

  private static GrpcRecord row() {
    return GrpcRecord.newBuilder().putProperties("n", GrpcValue.newBuilder().setInt64Value(1).build()).build();
  }

  private static void assertRefusedAsAnotherDatabase(final Throwable thrown) {
    assertThat(thrown).isInstanceOf(StatusRuntimeException.class);
    final Status status = ((StatusRuntimeException) thrown).getStatus();
    assertThat(status.getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(status.getDescription()).contains("different db").contains("'" + NO_SUCH_DATABASE + "'");
  }

  /** One session: the given {@code START}, one chunk of one row, then the {@code COMMIT} message. */
  private Outcome session(final Start.Builder start) throws InterruptedException {
    final Outcome outcome = new Outcome();
    final CountDownLatch done = new CountDownLatch(1);
    final StreamObserver<InsertRequest> request = asyncStub.insertBidirectional(new StreamObserver<>() {
      @Override
      public void onNext(final InsertResponse response) {
        outcome.responses.add(response);
      }

      @Override
      public void onError(final Throwable t) {
        outcome.error.set(t);
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    });
    request.onNext(InsertRequest.newBuilder().setStart(start).build());
    request.onNext(InsertRequest.newBuilder().setChunk(InsertChunk.newBuilder().setChunkSeq(1).addRows(row())).build());
    request.onNext(InsertRequest.newBuilder().setCommit(Commit.newBuilder().setCommit(true)).build());
    assertThat(done.await(30, TimeUnit.SECONDS)).as("the session ended").isTrue();
    return outcome;
  }

  @Test
  void bulkInsertTakesTheDatabaseOfTheRequest() {
    final String type = "DbFieldBulk";
    cmd("CREATE DOCUMENT TYPE " + type);

    final InsertSummary summary = stub.bulkInsert(BulkInsertRequest.newBuilder().setDatabase(getDatabaseName())
        .setOptions(InsertOptions.newBuilder().setTargetClass(type)).addRows(row()).build());

    assertThat(summary.getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }

  /** The rule of InsertStream (issue #6597): the database of the message wins over the one in the options. */
  @Test
  void bulkInsertPrefersTheDatabaseOfTheRequestToTheOneInTheOptions() {
    final String type = "DbFieldBulkWins";
    cmd("CREATE DOCUMENT TYPE " + type);

    final InsertSummary summary = stub.bulkInsert(BulkInsertRequest.newBuilder().setDatabase(getDatabaseName())
        .setOptions(InsertOptions.newBuilder().setDatabase(NO_SUCH_DATABASE).setTargetClass(type)).addRows(row()).build());

    assertThat(summary.getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }

  @Test
  void bulkInsertFallsBackToTheDatabaseInTheOptions() {
    final String type = "DbFieldBulkOptions";
    cmd("CREATE DOCUMENT TYPE " + type);

    final InsertSummary summary = stub.bulkInsert(BulkInsertRequest.newBuilder()
        .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type)).addRows(row()).build());

    assertThat(summary.getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }

  /**
   * Inside a transaction every database the request names must be the transaction's own (issue #13241): the database of the
   * request taking over the one in the options must not hide the options' from that check.
   */
  @Test
  void bulkInsertInATransactionStillRefusesAnotherDatabaseInTheOptions() {
    final String type = "DbFieldBulkTx";
    cmd("CREATE DOCUMENT TYPE " + type);
    final String txId = beginTransaction();
    try {
      assertRefusedAsAnotherDatabase(catchThrowable(() -> stub.bulkInsert(
          BulkInsertRequest.newBuilder().setDatabase(getDatabaseName())
              .setOptions(InsertOptions.newBuilder().setDatabase(NO_SUCH_DATABASE).setTargetClass(type)).addRows(row())
              .setTransaction(TransactionContext.newBuilder().setTransactionId(txId)).build())));
    } finally {
      rollback(txId);
    }
    assertThat(stored(type)).isZero();
  }

  @Test
  void insertBidirectionalTakesTheDatabaseOfStart() throws Exception {
    final String type = "DbFieldBidi";
    cmd("CREATE DOCUMENT TYPE " + type);

    final Outcome outcome = session(
        Start.newBuilder().setDatabase(getDatabaseName()).setOptions(InsertOptions.newBuilder().setTargetClass(type)));

    assertThat(outcome.error.get()).isNull();
    assertThat(outcome.summary().getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }

  @Test
  void insertBidirectionalPrefersTheDatabaseOfStartToTheOneInTheOptions() throws Exception {
    final String type = "DbFieldBidiWins";
    cmd("CREATE DOCUMENT TYPE " + type);

    final Outcome outcome = session(Start.newBuilder().setDatabase(getDatabaseName())
        .setOptions(InsertOptions.newBuilder().setDatabase(NO_SUCH_DATABASE).setTargetClass(type)));

    assertThat(outcome.error.get()).isNull();
    assertThat(outcome.summary().getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }

  @Test
  void insertBidirectionalFallsBackToTheDatabaseInTheOptions() throws Exception {
    final String type = "DbFieldBidiOptions";
    cmd("CREATE DOCUMENT TYPE " + type);

    final Outcome outcome = session(
        Start.newBuilder().setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type)));

    assertThat(outcome.error.get()).isNull();
    assertThat(outcome.summary().getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }

  /** As {@link #bulkInsertInATransactionStillRefusesAnotherDatabaseInTheOptions()}, for the {@code START} of a session. */
  @Test
  void insertBidirectionalInATransactionStillRefusesAnotherDatabaseInTheOptions() throws Exception {
    final String type = "DbFieldBidiTx";
    cmd("CREATE DOCUMENT TYPE " + type);
    final String txId = beginTransaction();
    try {
      final Outcome outcome = session(Start.newBuilder().setDatabase(getDatabaseName())
          .setOptions(InsertOptions.newBuilder().setDatabase(NO_SUCH_DATABASE).setTargetClass(type))
          .setTransaction(TransactionContext.newBuilder().setTransactionId(txId)));

      assertRefusedAsAnotherDatabase(outcome.error.get());
    } finally {
      rollback(txId);
    }
    assertThat(stored(type)).isZero();
  }
}
