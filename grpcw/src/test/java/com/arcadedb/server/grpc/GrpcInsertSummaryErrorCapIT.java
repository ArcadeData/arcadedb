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
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The summary of an insert RPC lists at most {@code MAX_REPORTED_ERRORS} row errors, and {@code failed} still counts every failed
 * row: a load with many bad rows used to answer one error per row, more than a default gRPC client reads.
 */
public class GrpcInsertSummaryErrorCapIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  private ManagedChannel                                  channel;
  private Channel                                         authenticated;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    authenticated = ClientInterceptors.intercept(channel, new ClientInterceptor() {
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

  private void cmd(final String sql) {
    stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCommand(sql).build());
  }

  @Test
  void theSummaryListsABoundedNumberOfRowErrorsAndCountsEveryFailedRow() {
    final String type = "ErrorCap" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);
    cmd("CREATE PROPERTY " + type + ".n INTEGER");
    cmd("ALTER PROPERTY " + type + ".n MANDATORY true");
    final int rows = 5000;
    final BulkInsertRequest.Builder request = BulkInsertRequest.newBuilder()
        .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type));
    for (int i = 0; i < rows; i++)
      request.addRows(GrpcRecord.newBuilder().putProperties(i % 2 == 0 ? "n" : "bad", GrpcValue.newBuilder().setInt32Value(i).build()));

    final InsertSummary summary = stub.bulkInsert(request.build());

    assertThat(summary.getReceived()).isEqualTo(rows);
    assertThat(summary.getInserted()).isEqualTo(rows / 2);
    assertThat(summary.getFailed()).as("failed counts every failed row").isEqualTo(rows / 2);
    assertThat(summary.getErrorsCount()).as("errors listed").isEqualTo(1000);
    assertThat(summary.getErrors(0).getRowIndex()).as("the first failed row is listed").isEqualTo(1);
  }

  /**
   * A count of errors bounds nothing when the rows are wide: each message echoes the record that failed, so a few hundred of them
   * were again more than the 4 MB a default client reads, here over an {@code InsertStream} of several chunks.
   */
  @Test
  void theSummaryOfAStreamOfWideFailedRowsIsReadableByADefaultClient() throws Exception {
    final String type = "ErrorCapWide" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);
    cmd("CREATE PROPERTY " + type + ".n INTEGER");
    cmd("ALTER PROPERTY " + type + ".n MANDATORY true");
    final int chunks = 4;
    final int rowsPerChunk = 200;
    final GrpcValue wide = GrpcValue.newBuilder().setStringValue("x".repeat(8000)).build();

    final CountDownLatch done = new CountDownLatch(1);
    final AtomicReference<InsertSummary> summaryRef = new AtomicReference<>();
    final AtomicReference<Throwable> errorRef = new AtomicReference<>();
    final StreamObserver<InsertChunk> request = ArcadeDbServiceGrpc.newStub(authenticated).insertStream(new StreamObserver<>() {
      @Override
      public void onNext(final InsertSummary summary) {
        summaryRef.set(summary);
      }

      @Override
      public void onError(final Throwable t) {
        errorRef.set(t);
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    });
    for (int c = 0; c < chunks; c++) {
      final InsertChunk.Builder chunk = InsertChunk.newBuilder().setSessionId(type).setChunkSeq(c).setLast(c == chunks - 1)
          .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type)
              .setTransactionMode(InsertOptions.TransactionMode.PER_BATCH));
      for (int i = 0; i < rowsPerChunk; i++)
        chunk.addRows(GrpcRecord.newBuilder().putProperties("bad", wide));
      request.onNext(chunk.build());
    }
    request.onCompleted();

    assertThat(done.await(60, TimeUnit.SECONDS)).as("the stream ends").isTrue();
    assertThat(errorRef.get()).as("the summary reaches a client with the default inbound limit").isNull();
    final InsertSummary summary = summaryRef.get();
    assertThat(summary).isNotNull();
    assertThat(summary.getFailed()).as("failed counts every failed row").isEqualTo(chunks * rowsPerChunk);
    assertThat(summary.getErrorsCount()).as("errors listed").isPositive().isLessThan(chunks * rowsPerChunk);
    assertThat(summary.getErrors(0).getRowIndex()).as("the first failed row is listed").isZero();
    assertThat(summary.getErrors(0).getMessage()).as("the message says what failed").contains("mandatory");
    assertThat(summary.getSerializedSize()).as("summary size").isLessThan(2 * 1024 * 1024);
  }

  @Test
  void theSummaryOfAStreamWithOneErrorPerChunkListsABoundedNumberOfThem() throws Exception {
    final String type = "ErrorCapChunks" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);
    final int chunks = 300;

    final CountDownLatch done = new CountDownLatch(1);
    final AtomicReference<InsertSummary> summaryRef = new AtomicReference<>();
    final StreamObserver<InsertChunk> request = ArcadeDbServiceGrpc.newStub(authenticated).insertStream(new StreamObserver<>() {
      @Override
      public void onNext(final InsertSummary summary) {
        summaryRef.set(summary);
      }

      @Override
      public void onError(final Throwable t) {
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    });
    // A blank key column is answered once per chunk, with or without rows in it
    request.onNext(InsertChunk.newBuilder().setOptions(
        InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type).addKeyColumns(" ")).build());
    for (int c = 1; c < chunks; c++)
      request.onNext(InsertChunk.getDefaultInstance());
    request.onCompleted();

    assertThat(done.await(60, TimeUnit.SECONDS)).as("the stream ends").isTrue();
    final InsertSummary summary = summaryRef.get();
    assertThat(summary).isNotNull();
    assertThat(summary.getFailed()).isEqualTo(chunks);
    assertThat(summary.getErrorsCount()).as("errors listed").isEqualTo(100);
    assertThat(summary.getErrors(99).getCode()).isEqualTo("INVALID_KEY_COLUMN");
  }

  @Test
  void theSummaryOfASessionWithOneErrorPerChunkListsABoundedNumberOfThem() throws Exception {
    final String type = "ErrorCapMissing" + System.currentTimeMillis();
    final int chunks = 150;

    final CountDownLatch done = new CountDownLatch(1);
    final AtomicReference<InsertSummary> summaryRef = new AtomicReference<>();
    final AtomicReference<Throwable> errorRef = new AtomicReference<>();
    final StreamObserver<InsertRequest> request = ArcadeDbServiceGrpc.newStub(authenticated)
        .insertBidirectional(new StreamObserver<>() {
          @Override
          public void onNext(final InsertResponse response) {
            if (response.hasCommitted())
              summaryRef.set(response.getCommitted().getSummary());
          }

          @Override
          public void onError(final Throwable t) {
            errorRef.set(t);
            done.countDown();
          }

          @Override
          public void onCompleted() {
            done.countDown();
          }
        });
    // The target type does not exist: every chunk fails as a whole and the session goes on
    request.onNext(InsertRequest.newBuilder().setStart(Start.newBuilder()
        .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type))).build());
    for (int c = 1; c <= chunks; c++)
      request.onNext(InsertRequest.newBuilder()
          .setChunk(InsertChunk.newBuilder().setChunkSeq(c).addRows(GrpcRecord.getDefaultInstance())).build());
    request.onNext(InsertRequest.newBuilder().setCommit(Commit.newBuilder().setCommit(true)).build());

    assertThat(done.await(60, TimeUnit.SECONDS)).as("the stream ends").isTrue();
    assertThat(errorRef.get()).isNull();
    final InsertSummary summary = summaryRef.get();
    assertThat(summary).isNotNull();
    assertThat(summary.getFailed()).isEqualTo(chunks);
    assertThat(summary.getErrorsCount()).as("errors listed").isEqualTo(100);
    assertThat(summary.getErrors(99).getRowIndex()).isEqualTo(-1);
  }
}
