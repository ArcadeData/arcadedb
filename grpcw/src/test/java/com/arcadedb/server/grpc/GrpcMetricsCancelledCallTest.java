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

import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.ServerCalls;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A call the client cancels (or whose deadline passes) is never closed by the application: {@code ServerCalls} skips {@code close()}
 * once the call is cancelled. {@link GrpcMetricsInterceptor} recorded the duration and the error in {@code close()} only, so such a
 * call was counted in {@code grpc.requests.total} and in neither {@code grpc.request.duration} nor {@code grpc.errors.total}. Runs
 * through a real in-process channel, so the listener the transport drives is the one the interceptor returns.
 */
class GrpcMetricsCancelledCallTest {
  private static final String METHOD = "arcadedb.test.Svc/Hold";

  private static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
    @Override
    public InputStream stream(final byte[] value) {
      return new ByteArrayInputStream(value);
    }

    @Override
    public byte[] parse(final InputStream stream) {
      try {
        return stream.readAllBytes();
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  };

  private final SimpleMeterRegistry registry  = new SimpleMeterRegistry();
  private final CountDownLatch      started   = new CountDownLatch(1);
  private final CountDownLatch      cancelled = new CountDownLatch(1);
  private final MethodDescriptor<byte[], byte[]> method = MethodDescriptor.<byte[], byte[]>newBuilder()
      .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName(METHOD).setRequestMarshaller(BYTES).setResponseMarshaller(BYTES)
      .build();

  private Server         server;
  private ManagedChannel channel;
  // set by the test: true answers the call, false holds it open until the client cancels
  private volatile boolean answer;

  @BeforeEach
  void startServer() throws IOException {
    final String name = "cancelled-call-" + UUID.randomUUID();
    final ServerServiceDefinition service = ServerServiceDefinition.builder("arcadedb.test.Svc")
        .addMethod(method, ServerCalls.asyncUnaryCall((request, observer) -> {
          if (answer) {
            observer.onNext(new byte[0]);
            observer.onCompleted();
            return;
          }
          ((ServerCallStreamObserver<byte[]>) observer).setOnCancelHandler(cancelled::countDown);
          started.countDown();
        })).build();
    server = InProcessServerBuilder.forName(name).directExecutor()
        .addService(ServerInterceptors.intercept(service, new GrpcMetricsInterceptor(registry))).build().start();
    channel = InProcessChannelBuilder.forName(name).directExecutor().build();
  }

  @AfterEach
  void stopServer() {
    channel.shutdownNow();
    server.shutdownNow();
  }

  @Test
  @Timeout(60)
  void aCancelledCallIsCountedAsACancelledOneAndRequestsEqualDurations() throws Exception {
    // one call answered, one the client cancels
    answer = true;
    final CountDownLatch done = new CountDownLatch(1);
    final ClientCall<byte[], byte[]> ok = channel.newCall(method, CallOptions.DEFAULT);
    ok.start(new ClientCall.Listener<>() {
      @Override
      public void onClose(final Status status, final Metadata trailers) {
        done.countDown();
      }
    }, new Metadata());
    ok.sendMessage(new byte[0]);
    ok.halfClose();
    ok.request(1);
    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

    answer = false;
    final ClientCall<byte[], byte[]> held = channel.newCall(method, CallOptions.DEFAULT);
    held.start(new ClientCall.Listener<>() {
    }, new Metadata());
    held.sendMessage(new byte[0]);
    held.halfClose();
    held.request(1);
    assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
    held.cancel("the client gave up", null);
    assertThat(cancelled.await(30, TimeUnit.SECONDS)).isTrue();

    final Counter requests = registry.find(GrpcMetricsInterceptor.REQUESTS_METER).tag("method", METHOD).counter();
    assertThat(requests.count()).isEqualTo(2.0);

    final Timer okDuration = registry.find(GrpcMetricsInterceptor.DURATION_METER).tag("method", METHOD).tag("status", "OK").timer();
    final Timer cancelledDuration = registry.find(GrpcMetricsInterceptor.DURATION_METER).tag("method", METHOD).tag("status", "CANCELLED")
        .timer();
    assertThat(okDuration).isNotNull();
    assertThat(cancelledDuration).as("the cancelled call has a duration").isNotNull();
    assertThat(okDuration.count() + cancelledDuration.count()).as("every request that is not in flight has a duration")
        .isEqualTo((long) requests.count());

    final Counter errors = registry.find(GrpcMetricsInterceptor.ERRORS_METER).tag("method", METHOD).tag("status", "CANCELLED").counter();
    assertThat(errors).as("the cancelled call is an error").isNotNull();
    assertThat(errors.count()).isEqualTo(1.0);
  }
}
