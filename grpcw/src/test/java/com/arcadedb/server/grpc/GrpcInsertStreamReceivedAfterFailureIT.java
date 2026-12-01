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
 * After a transaction-level failure {@code InsertStream} drains the chunks that still arrive without applying them. Those rows were
 * sent and not applied: they count as received and failed, as the rows of the failing chunk that were not reached do. They were
 * counted nowhere, so the summary reported fewer rows received than the client sent.
 */
public class GrpcInsertStreamReceivedAfterFailureIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub         asyncStub;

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

  private String uniqueType(final String prefix) {
    final String type = prefix + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + type);
    cmd("CREATE PROPERTY " + type + ".k LONG");
    cmd("CREATE INDEX ON " + type + " (k) UNIQUE");
    return type;
  }

  private static InsertChunk chunk(final InsertOptions options, final long... keys) {
    final InsertChunk.Builder chunk = InsertChunk.newBuilder();
    if (options != null)
      chunk.setOptions(options);
    for (final long key : keys)
      chunk.addRows(GrpcRecord.newBuilder().putProperties("k", GrpcValue.newBuilder().setInt64Value(key).build()));
    return chunk.build();
  }

  @Test
  void chunksDrainedAfterAFailureAreCountedAsReceivedAndFailed() throws Exception {
    final String type = uniqueType("DrainedChunks");
    final InsertOptions options = InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type)
        .setTransactionMode(InsertOptions.TransactionMode.PER_ROW).build();
    final AtomicReference<InsertSummary> summary = new AtomicReference<>();
    final CountDownLatch done = new CountDownLatch(1);
    final StreamObserver<InsertChunk> request = asyncStub.insertStream(new StreamObserver<>() {
      @Override
      public void onNext(final InsertSummary value) {
        summary.set(value);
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
    // PER_ROW: the key 0 is stored by the first row, the second row repeats it and fails the stream at its commit; the two
    // chunks after that are drained
    request.onNext(chunk(options, 0, 0));
    request.onNext(chunk(null, 1, 2, 3));
    request.onNext(chunk(null, 4, 5));
    request.onCompleted();
    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

    final InsertSummary s = summary.get();
    assertThat(s).isNotNull();
    assertThat(s.getReceived()).as("rows sent").isEqualTo(7);
    assertThat(s.getInserted()).isEqualTo(1);
    assertThat(s.getFailed()).as("rows not applied").isEqualTo(6);
    assertThat(stored(type)).isEqualTo(1);
  }
}
