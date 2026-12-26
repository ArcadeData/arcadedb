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
import com.arcadedb.engine.ComponentFile;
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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for issue #13241: a request that carries the id of a transaction begun on database A and names
 * database B used to run in A and answer as a success, so the caller never learned that B was not touched. It is refused
 * now, as HTTP refuses it ("Invalid transactional context (different db)"), wherever the request names the database: on
 * the request itself, on its TransactionContext, on the insert options or on the insert stream's first chunk.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class GrpcTransactionOtherDatabaseIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password",
      Metadata.ASCII_STRING_MARSHALLER);
  private static final String               TYPE            = "Marker13241";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub         asyncStub;
  private String                                          a;
  private String                                          b;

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
    asyncStub = ArcadeDbServiceGrpc.newStub(authenticated);

    a = getDatabaseName();
    b = "otherdb13241_" + System.nanoTime();
    getServer(0).createDatabase(b, ComponentFile.MODE.READ_WRITE);
    getServer(0).getDatabaseForOperator(a).command("sql", "CREATE VERTEX TYPE " + TYPE + " IF NOT EXISTS");
    getServer(0).getDatabaseForOperator(b).command("sql", "CREATE VERTEX TYPE " + TYPE + " IF NOT EXISTS");
  }

  @AfterEach
  void teardown() throws InterruptedException {
    channel.shutdownNow();
    channel.awaitTermination(5, TimeUnit.SECONDS);
    if (getServer(0).existsDatabase(b))
      getServer(0).getDatabaseForOperator(b).getEmbedded().drop();
    getServer(0).getDatabaseForOperator(a).command("sql", "DROP TYPE " + TYPE + " IF EXISTS UNSAFE");
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private long count(final String database) {
    return getServer(0).getDatabaseForOperator(database).query("sql", "SELECT count(*) AS total FROM " + TYPE).next()
        .<Long>getProperty("total");
  }

  private String beginOn(final String database) {
    return stub.beginTransaction(BeginTransactionRequest.newBuilder().setDatabase(database).setCredentials(credentials()).build())
        .getTransactionId();
  }

  private TransactionContext transaction(final String txId, final String database) {
    return TransactionContext.newBuilder().setTransactionId(txId).setDatabase(database).build();
  }

  private ExecuteCommandRequest insert(final String database, final TransactionContext transaction) {
    return ExecuteCommandRequest.newBuilder().setDatabase(database).setCredentials(credentials())
        .setCommand("INSERT INTO " + TYPE + " SET x = 1").setTransaction(transaction).build();
  }

  private CommitTransactionResponse commit(final String txId, final String database) {
    return stub.commitTransaction(
        CommitTransactionRequest.newBuilder().setTransaction(transaction(txId, database)).setCredentials(credentials()).build());
  }

  private GrpcRecord row() {
    return GrpcRecord.newBuilder().setType(TYPE).putProperties("x", GrpcValue.newBuilder().setInt32Value(1).build()).build();
  }

  private InsertOptions insertOptions(final String database) {
    return InsertOptions.newBuilder().setDatabase(database).setCredentials(credentials()).setTargetClass(TYPE).build();
  }

  /**
   * The refusal names both databases, so the caller can tell which of the two it mixed up.
   */
  private void assertRefused(final Throwable thrown) {
    assertThat(thrown).isInstanceOf(StatusRuntimeException.class);
    final Status status = ((StatusRuntimeException) thrown).getStatus();
    assertThat(status.getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(status.getDescription()).contains("different db").contains("'" + a + "'").contains("'" + b + "'");
  }

  /**
   * The transaction the refused request named is still open and still empty: committing it publishes nothing, in either
   * database.
   */
  private void assertNothingWasWritten(final String txId) {
    assertThat(commit(txId, a).getCommitted()).as("the refusal leaves the transaction open").isTrue();
    assertThat(count(a)).as("rows in the transaction's database").isZero();
    assertThat(count(b)).as("rows in the database the request named").isZero();
  }

  @Test
  void aCommandNamingAnotherDatabaseIsRefused() {
    final String txId = beginOn(a);

    assertRefused(catchThrowable(() -> stub.executeCommand(insert(b, transaction(txId, "")))));

    assertNothingWasWritten(txId);
  }

  @Test
  void aCommandWhoseTransactionContextNamesAnotherDatabaseIsRefused() {
    final String txId = beginOn(a);

    assertRefused(catchThrowable(() -> stub.executeCommand(insert(a, transaction(txId, b)))));
    assertRefused(catchThrowable(() -> stub.executeCommand(insert("", transaction(txId, b)))));

    assertNothingWasWritten(txId);
  }

  @Test
  void aQueryNamingAnotherDatabaseIsRefused() {
    final String txId = beginOn(a);
    assertThat(stub.executeCommand(insert(a, transaction(txId, a))).getSuccess()).isTrue();

    // Answered from A, the uncommitted row included, the query would report one row "of B"
    assertRefused(catchThrowable(() -> stub.executeQuery(
        ExecuteQueryRequest.newBuilder().setDatabase(b).setCredentials(credentials()).setQuery("SELECT FROM " + TYPE)
            .setTransaction(transaction(txId, "")).build())));
    assertRefused(catchThrowable(() -> stub.streamQuery(
        StreamQueryRequest.newBuilder().setDatabase(b).setCredentials(credentials()).setQuery("SELECT FROM " + TYPE)
            .setTransaction(transaction(txId, "")).build()).hasNext()));

    assertThat(stub.rollbackTransaction(
        RollbackTransactionRequest.newBuilder().setTransaction(transaction(txId, a)).setCredentials(credentials()).build())
        .getRolledBack()).isTrue();
  }

  @Test
  void aBulkInsertNamingAnotherDatabaseIsRefused() {
    final String txId = beginOn(a);

    // On the request
    assertRefused(catchThrowable(() -> stub.bulkInsert(
        BulkInsertRequest.newBuilder().setDatabase(b).setCredentials(credentials()).setOptions(insertOptions(a)).addRows(row())
            .setTransaction(transaction(txId, "")).build())));
    // On the options, the database a bulk insert outside a transaction opens
    assertRefused(catchThrowable(() -> stub.bulkInsert(
        BulkInsertRequest.newBuilder().setCredentials(credentials()).setOptions(insertOptions(b)).addRows(row())
            .setTransaction(transaction(txId, "")).build())));

    assertNothingWasWritten(txId);
  }

  @Test
  void anInsertStreamNamingAnotherDatabaseIsRefused() throws InterruptedException {
    final String txId = beginOn(a);

    // On the chunk
    assertRefused(insertStream(
        InsertChunk.newBuilder().setDatabase(b).setCredentials(credentials()).setOptions(insertOptions("")).setSessionId("s1")
            .setChunkSeq(1).addRows(row()).setTransaction(transaction(txId, "")).build()));
    // On the options
    assertRefused(insertStream(
        InsertChunk.newBuilder().setCredentials(credentials()).setOptions(insertOptions(b)).setSessionId("s2").setChunkSeq(1)
            .addRows(row()).setTransaction(transaction(txId, "")).build()));

    assertNothingWasWritten(txId);
  }

  @Test
  void aBidirectionalInsertNamingAnotherDatabaseIsRefused() throws InterruptedException {
    final String txId = beginOn(a);

    assertRefused(insertBidirectional(
        Start.newBuilder().setDatabase(b).setCredentials(credentials()).setOptions(insertOptions(a)).setSessionId("b1")
            .setTransaction(transaction(txId, "")).build()));
    assertRefused(insertBidirectional(
        Start.newBuilder().setDatabase(a).setCredentials(credentials()).setOptions(insertOptions(b)).setSessionId("b2")
            .setTransaction(transaction(txId, "")).build()));

    assertNothingWasWritten(txId);
  }

  @Test
  void aCommitOrRollbackNamingAnotherDatabaseIsRefusedAndLeavesTheTransactionOpen() {
    final String txId = beginOn(a);
    assertThat(stub.executeCommand(insert(a, transaction(txId, a))).getSuccess()).isTrue();

    assertRefused(catchThrowable(() -> commit(txId, b)));
    assertRefused(catchThrowable(() -> stub.rollbackTransaction(
        RollbackTransactionRequest.newBuilder().setTransaction(transaction(txId, b)).setCredentials(credentials()).build())));
    assertThat(count(a)).as("nothing is published by a refused commit").isZero();

    assertThat(commit(txId, a).getCommitted()).as("the transaction survived both refusals").isTrue();
    assertThat(count(a)).isEqualTo(1);
    assertThat(count(b)).isZero();
  }

  /**
   * What must keep working: the transaction id alone selects the database, so a request that names the transaction's own
   * database, or none at all, runs in it.
   */
  @Test
  void aMatchingOrBlankDatabaseStillRunsInTheTransaction() throws InterruptedException {
    final String txId = beginOn(a);

    assertThat(stub.executeCommand(insert(a, transaction(txId, a))).getSuccess()).isTrue();
    assertThat(stub.executeCommand(insert(a, transaction(txId, ""))).getSuccess()).isTrue();
    assertThat(stub.executeCommand(insert("", transaction(txId, ""))).getSuccess()).isTrue();
    assertThat(stub.bulkInsert(
        BulkInsertRequest.newBuilder().setDatabase(a).setCredentials(credentials()).setOptions(insertOptions(a)).addRows(row())
            .setTransaction(transaction(txId, a)).build()).getInserted()).isEqualTo(1);
    assertThat(stub.bulkInsert(
        BulkInsertRequest.newBuilder().setCredentials(credentials()).setOptions(insertOptions("")).addRows(row())
            .setTransaction(transaction(txId, "")).build()).getInserted()).isEqualTo(1);

    final ExecuteQueryResponse inTransaction = stub.executeQuery(
        ExecuteQueryRequest.newBuilder().setCredentials(credentials()).setQuery("SELECT FROM " + TYPE)
            .setTransaction(transaction(txId, "")).build());
    assertThat(inTransaction.getResults(0).getRecordsCount()).isEqualTo(5);

    assertThat(commit(txId, "").getCommitted()).isTrue();
    assertThat(count(a)).isEqualTo(5);
    assertThat(count(b)).isZero();
  }

  /**
   * Sends one chunk and half-closes; answers the error the stream ended with, or null when it completed.
   */
  private Throwable insertStream(final InsertChunk chunk) throws InterruptedException {
    final TerminalObserver<InsertSummary> terminal = new TerminalObserver<>();
    final StreamObserver<InsertChunk> requests = asyncStub.insertStream(terminal);
    requests.onNext(chunk);
    requests.onCompleted();
    return terminal.awaitError();
  }

  private Throwable insertBidirectional(final Start start) throws InterruptedException {
    final TerminalObserver<InsertResponse> terminal = new TerminalObserver<>();
    final StreamObserver<InsertRequest> requests = asyncStub.insertBidirectional(terminal);
    requests.onNext(InsertRequest.newBuilder().setStart(start).build());
    requests.onCompleted();
    return terminal.awaitError();
  }

  private static final class TerminalObserver<T> implements StreamObserver<T> {
    private final CountDownLatch             done  = new CountDownLatch(1);
    private final AtomicReference<Throwable> error = new AtomicReference<>();

    @Override
    public void onNext(final T value) {
      // Only the terminal matters here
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

    Throwable awaitError() throws InterruptedException {
      assertThat(done.await(30, TimeUnit.SECONDS)).as("the stream reached a terminal").isTrue();
      return error.get();
    }
  }
}
