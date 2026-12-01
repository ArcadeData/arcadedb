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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code BulkInsertRequest.database} and {@code Start.database} name the database of the call, as {@code InsertChunk.database} does
 * for InsertStream. They were ignored: only {@code InsertOptions.database} was read, and a call that set the documented field alone
 * was refused with "Invalid database name: name is required".
 */
public class GrpcInsertDatabaseFieldIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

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

  /** One session: {@code START}, one chunk of {@code rows} rows, then the {@code COMMIT} message. */
  private Outcome session(final String typeName, final InsertOptions.TransactionMode mode, final int serverBatchSize, final int rows,
      final Commit.Builder commit) throws InterruptedException {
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
    request.onNext(InsertRequest.newBuilder().setStart(Start.newBuilder().setOptions(
        InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(typeName).setTransactionMode(mode)
            .setServerBatchSize(serverBatchSize))).build());
    final InsertChunk.Builder chunk = InsertChunk.newBuilder().setChunkSeq(1);
    for (int i = 0; i < rows; i++)
      chunk.addRows(GrpcRecord.newBuilder().putProperties("n", GrpcValue.newBuilder().setInt64Value(i).build()));
    request.onNext(InsertRequest.newBuilder().setChunk(chunk).build());
    request.onNext(InsertRequest.newBuilder().setCommit(commit).build());
    assertThat(done.await(30, TimeUnit.SECONDS)).as("the session ended").isTrue();
    return outcome;
  }

  @Test
  void bulkInsertTakesTheDatabaseOfTheRequest() {
    final String type = "DbFieldBulk" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);

    final InsertSummary summary = stub.bulkInsert(BulkInsertRequest.newBuilder().setDatabase(getDatabaseName())
        .setOptions(InsertOptions.newBuilder().setTargetClass(type))
        .addRows(GrpcRecord.newBuilder().putProperties("n", GrpcValue.newBuilder().setInt64Value(1).build())).build());

    assertThat(summary.getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }

  @Test
  void insertBidirectionalTakesTheDatabaseOfStart() throws Exception {
    final String type = "DbFieldBidi" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);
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
    request.onNext(InsertRequest.newBuilder().setStart(Start.newBuilder().setDatabase(getDatabaseName())
        .setOptions(InsertOptions.newBuilder().setTargetClass(type))).build());
    request.onNext(InsertRequest.newBuilder().setChunk(InsertChunk.newBuilder().setChunkSeq(1)
        .addRows(GrpcRecord.newBuilder().putProperties("n", GrpcValue.newBuilder().setInt64Value(1).build()))).build());
    request.onNext(InsertRequest.newBuilder().setCommit(Commit.newBuilder().setCommit(true)).build());
    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

    assertThat(outcome.error.get()).isNull();
    assertThat(outcome.summary().getInserted()).isEqualTo(1);
    assertThat(stored(type)).isEqualTo(1);
  }
}
