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
import com.arcadedb.server.ServerPlugin;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.awaitility.Awaitility.await;

// Regression: #5048
/**
 * SEC-7 (issue #5048): an authenticated client that loops {@code beginTransaction} without committing must be capped.
 * Once the configured concurrent-transaction limit is reached, further {@code beginTransaction} calls are rejected
 * with {@code RESOURCE_EXHAUSTED} instead of allocating an unbounded number of dedicated executor threads.
 */
public class GrpcTransactionLimitIT extends BaseGrpcServerTest {

  private static final String MAX_TX    = "3";

  private static final Metadata.Key<String> USER_HEADER     =
      Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER =
      Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER =
      Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub authenticatedStub;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub         asyncStub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
    // Reap-window disabled long enough that the cap (not the reaper) is what rejects; small global cap.
    System.setProperty("arcadedb.grpc.maxConcurrentTransactions", MAX_TX);
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final Channel authenticatedChannel = ClientInterceptors.intercept(channel, new AuthClientInterceptor());
    authenticatedStub = ArcadeDbServiceGrpc.newBlockingStub(authenticatedChannel);
    asyncStub = ArcadeDbServiceGrpc.newStub(authenticatedChannel);
  }

  @AfterEach
  void teardownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
    System.clearProperty("arcadedb.grpc.maxConcurrentTransactions");
  }

  private class AuthClientInterceptor implements ClientInterceptor {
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
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private ArcadeDbGrpcService grpcService() {
    for (final ServerPlugin plugin : getServer(0).getPlugins()) {
      if (plugin instanceof GrpcServerPlugin grpcPlugin)
        return grpcPlugin.getService();
    }
    throw new IllegalStateException("GrpcServerPlugin not found");
  }

  private String begin() {
    final BeginTransactionResponse response = authenticatedStub.beginTransaction(
        BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build());
    return response.getTransactionId();
  }

  private void rollback(final String txId) {
    authenticatedStub.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials())
        .setTransaction(TransactionContext.newBuilder().setTransactionId(txId).setDatabase(getDatabaseName()).build())
        .build());
  }

  @Test
  void beginTransactionFloodIsCappedWithResourceExhausted() {
    final ArcadeDbGrpcService service = grpcService();
    final List<String> open = new ArrayList<>();

    try {
      // Open transactions up to the configured cap.
      for (int i = 0; i < Integer.parseInt(MAX_TX); i++)
        open.add(begin());

      assertThat(service.getActiveTransactionCount()).isEqualTo(Integer.parseInt(MAX_TX));

      // The next beginTransaction must be rejected with RESOURCE_EXHAUSTED, not allocate another executor thread.
      final StatusRuntimeException error = catchThrowableOfType(this::begin, StatusRuntimeException.class);
      assertThat(error).isNotNull();
      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

      // The active count must not have grown past the cap.
      assertThat(service.getActiveTransactionCount()).isEqualTo(Integer.parseInt(MAX_TX));

      // Releasing a slot (rollback) must let a new transaction start again.
      rollback(open.remove(0));
      final String reopened = begin();
      assertThat(reopened).isNotEmpty();
      open.add(reopened);
    } finally {
      for (final String txId : open) {
        try {
          rollback(txId);
        } catch (final RuntimeException ignore) {
          // best-effort cleanup
        }
      }
    }
  }

  /** A bidirectional insert holds a transaction from its START on, so it counts as one: over the wire, cancellation included. */
  @Test
  void bidirectionalInsertsCountAsTransactions() {
    final ArcadeDbGrpcService service = grpcService();
    final int cap = Integer.parseInt(MAX_TX);
    final List<StreamObserver<InsertRequest>> open = new ArrayList<>();
    try {
      for (int i = 0; i < cap; i++) {
        final CompletableFuture<Status.Code> answer = new CompletableFuture<>();
        open.add(startInsert(answer));
        assertThat(answer).succeedsWithin(Duration.ofSeconds(30)).isEqualTo(Status.Code.OK);
      }

      final CompletableFuture<Status.Code> refused = new CompletableFuture<>();
      startInsert(refused);
      assertThat(refused).succeedsWithin(Duration.ofSeconds(30)).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      final StatusRuntimeException error = catchThrowableOfType(this::begin, StatusRuntimeException.class);
      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

      open.remove(0).onError(Status.CANCELLED.asRuntimeException());
      await().atMost(Duration.ofSeconds(30)).until(() -> service.getTransactionCountForPrincipal("root") == cap - 1);
      rollback(begin());
    } finally {
      for (final StreamObserver<InsertRequest> stream : open)
        stream.onError(Status.CANCELLED.asRuntimeException());
    }
    await().atMost(Duration.ofSeconds(30)).until(() -> service.getTransactionCountForPrincipal("root") == 0);
  }

  /** Opens an insert session, telling how the server answered its START. */
  private StreamObserver<InsertRequest> startInsert(final CompletableFuture<Status.Code> answer) {
    final StreamObserver<InsertRequest> stream = asyncStub.insertBidirectional(new StreamObserver<>() {
      @Override
      public void onNext(final InsertResponse value) {
        answer.complete(Status.Code.OK);
      }

      @Override
      public void onError(final Throwable t) {
        answer.complete(Status.fromThrowable(t).getCode());
      }

      @Override
      public void onCompleted() {
        // the session is never committed here
      }
    });
    stream.onNext(InsertRequest.newBuilder().setStart(Start.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setOptions(InsertOptions.newBuilder().setTargetClass("V1").setTransactionMode(InsertOptions.TransactionMode.PER_STREAM))).build());
    return stream;
  }
}
