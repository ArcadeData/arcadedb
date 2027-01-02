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
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.Collection;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Regression: #15953
/**
 * Issue #15953: a call counted in {@code grpc.requests.total} that ended without the handler closing it, and without the
 * transport cancelling it, had no sample in {@code grpc.request.duration} and was no error in {@code grpc.errors.total},
 * whatever status its client received. Two ways to get there: an exception that escapes the handler (gRPC closes the stream
 * itself, under the call the interceptor wrapped), and a refusal by an interceptor that runs outside the metrics one (the
 * admission gate, the request size limit), which closes the call it was given.
 * <p>
 * Every case runs through a real in-process channel and compares the {@code status} tag with the status the client received.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Timeout(120)
class GrpcMetricsEndedCallTest {
  private static final String SERVICE = "arcadedb.test.Svc";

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

  /** A request marshaller the server cannot parse with: gRPC ends the call before any listener of the application sees it. */
  private static final MethodDescriptor.Marshaller<byte[]> UNPARSEABLE = new MethodDescriptor.Marshaller<>() {
    @Override
    public InputStream stream(final byte[] value) {
      return new ByteArrayInputStream(value);
    }

    @Override
    public byte[] parse(final InputStream stream) {
      throw new IllegalArgumentException("the request cannot be parsed");
    }
  };

  private static final MethodDescriptor<byte[], byte[]> HANDLE  = method("Handle", BYTES);
  private static final MethodDescriptor<byte[], byte[]> START   = method("Start", BYTES);
  private static final MethodDescriptor<byte[], byte[]> GARBLED = method("Garbled", UNPARSEABLE);

  private final SimpleMeterRegistry    registry = new SimpleMeterRegistry();
  private final GrpcMetricsInterceptor metrics  = new GrpcMetricsInterceptor(registry);

  // What the handler of HANDLE throws, and the handler of START throws from startCall: null answers the call
  private volatile Supplier<RuntimeException> failure;
  // What the handler of ExecuteCommand answers
  private volatile boolean                    commandSucceeds = true;

  private final ServerMethodDefinition<ExecuteCommandRequest, ExecuteCommandResponse> limitedCommand = limitedCommand();

  private Server         server;
  private ManagedChannel channel;

  @AfterEach
  void stopServer() {
    if (channel != null)
      channel.shutdownNow();
    if (server != null)
      server.shutdownNow();
    GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
  }

  @ParameterizedTest(name = "observed outside = {0}")
  @ValueSource(booleans = { false, true })
  void anExceptionThatEscapesTheHandlerIsRecordedWithTheStatusTheClientReceived(final boolean observed) throws IOException {
    start(chain(observed));
    failure = () -> new IllegalStateException("the handler broke");

    final Status.Code received = call(HANDLE);

    assertThat(received).isEqualTo(Status.Code.UNKNOWN);
    assertRecordedOnce(HANDLE, received);
  }

  /** gRPC does not answer with the status of an exception a listener throws: the client reads UNKNOWN, and so must the meters. */
  @ParameterizedTest(name = "observed outside = {0}")
  @ValueSource(booleans = { false, true })
  void aStatusExceptionThatEscapesTheHandlerIsRecordedWithTheStatusTheClientReceived(final boolean observed) throws IOException {
    start(chain(observed));
    failure = () -> Status.PERMISSION_DENIED.withDescription("thrown, not answered").asRuntimeException();

    final Status.Code received = call(HANDLE);

    assertRecordedOnce(HANDLE, received);
  }

  @ParameterizedTest(name = "observed outside = {0}")
  @ValueSource(booleans = { false, true })
  void anExceptionFromStartingTheCallIsRecordedWithTheStatusTheClientReceived(final boolean observed) throws IOException {
    start(chain(observed));
    failure = () -> new IllegalStateException("the call could not start");

    final Status.Code received = call(START);

    assertThat(received).isEqualTo(Status.Code.UNKNOWN);
    assertRecordedOnce(START, received);
  }

  /** Unlike a listener's, the status of an exception thrown while the call starts is the one gRPC answers with. */
  @ParameterizedTest(name = "observed outside = {0}")
  @ValueSource(booleans = { false, true })
  void aStatusExceptionFromStartingTheCallIsRecordedWithTheStatusTheClientReceived(final boolean observed) throws IOException {
    start(chain(observed));
    failure = () -> Status.FAILED_PRECONDITION.withDescription("thrown while starting").asRuntimeException();

    final Status.Code received = call(START);

    assertThat(received).isEqualTo(Status.Code.FAILED_PRECONDITION);
    assertRecordedOnce(START, received);
  }

  /** gRPC ends a call whose request cannot be parsed without telling any listener why: only its completion is seen. */
  @ParameterizedTest(name = "observed outside = {0}")
  @ValueSource(booleans = { false, true })
  void aCallGrpcEndsByItselfIsRecordedWithTheStatusTheClientReceived(final boolean observed) throws IOException {
    start(chain(observed));

    final Status.Code received = call(GARBLED);

    assertThat(received).isEqualTo(Status.Code.UNKNOWN);
    // Recorded when the call completes, which the server is told after the client
    await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertRecordedOnce(GARBLED, received));
  }

  /** The admission gate runs outside the metrics interceptor and closes the call it was given, not the one the handler has. */
  @Test
  void aCallRefusedByTheAdmissionGateIsRecordedWithTheStatusTheClientReceived() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);
    start(metrics, new GrpcAdmissionInterceptor(null), GrpcRequestSizeLimit.interceptor(), metrics.closeObserver());
    final MethodDescriptor<ExecuteCommandRequest, ExecuteCommandResponse> method = ArcadeDbServiceGrpc.getExecuteCommandMethod();

    // On a thread of its own: a thread that holds a slot shares it with the next call it admits
    final QueryAdmissionGate.Ticket busy = CompletableFuture.supplyAsync(() -> QueryAdmissionGate.getInstance().admit())
        .get(30, TimeUnit.SECONDS);
    final Status.Code refused;
    try {
      refused = call(method, ExecuteCommandRequest.getDefaultInstance());
    } finally {
      busy.close();
    }

    assertThat(refused).as("the call was refused").isNotEqualTo(Status.Code.OK);
    assertRecordedOnce(method, refused);

    // And the same chain still records a call it serves, once
    assertThat(call(method, ExecuteCommandRequest.getDefaultInstance())).isEqualTo(Status.Code.OK);
    assertThat(requests(method)).isEqualTo(2.0);
    assertThat(durations(method, Status.Code.OK)).isEqualTo(1L);
    assertThat(durations(method, refused)).isEqualTo(1L);
    assertThat(errors(method)).hasSize(1);
  }

  /** The size limit answers a request over it from outside every other interceptor, by closing the call it was given. */
  @Test
  void aRequestRefusedByTheSizeLimitIsRecordedWithTheStatusTheClientReceived() throws IOException {
    start(metrics, new GrpcAdmissionInterceptor(null), GrpcRequestSizeLimit.interceptor(), metrics.closeObserver());
    final MethodDescriptor<ExecuteCommandRequest, ExecuteCommandResponse> method = limitedCommand.getMethodDescriptor();

    final Status.Code refused = call(method, ExecuteCommandRequest.newBuilder().setCommand("x".repeat(1024)).build());

    assertThat(refused).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertRecordedOnce(method, refused);
  }

  /** A failure answered in-band, in a call closed OK, is still an error once a second part of the interceptor sees the close. */
  @Test
  void anInBandFailureIsStillAnErrorWhenTheCloseIsObservedOutside() throws IOException {
    start(metrics, new GrpcAdmissionInterceptor(null), GrpcRequestSizeLimit.interceptor(), metrics.closeObserver());
    final MethodDescriptor<ExecuteCommandRequest, ExecuteCommandResponse> method = ArcadeDbServiceGrpc.getExecuteCommandMethod();
    commandSucceeds = false;

    assertThat(call(method, ExecuteCommandRequest.getDefaultInstance())).isEqualTo(Status.Code.OK);

    assertThat(requests(method)).isEqualTo(1.0);
    assertThat(durations(method, Status.Code.OK)).isEqualTo(1L);
    assertThat(registry.find(GrpcMetricsInterceptor.DURATION_METER).timers()).hasSize(1);
    assertThat(errors(method)).hasSize(1);
    assertThat(errors(method).iterator().next().count()).isEqualTo(1.0);
  }

  /**
   * What is counted does not change: a call refused before it reaches the metrics interceptor, as an unauthenticated call of the
   * data plane is, leaves no meter behind although the outer part saw it closed.
   */
  @Test
  void aCallRefusedBeforeItIsCountedLeavesNoMeter() throws IOException {
    final ServerInterceptor refuseAll = new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
          final ServerCallHandler<ReqT, RespT> next) {
        call.close(Status.UNAUTHENTICATED.withDescription("Authentication required"), new Metadata());
        return new ServerCall.Listener<>() {
        };
      }
    };
    start(metrics, refuseAll, metrics.closeObserver());

    assertThat(call(HANDLE)).isEqualTo(Status.Code.UNAUTHENTICATED);

    assertThat(registry.getMeters()).isEmpty();
  }

  @ParameterizedTest(name = "observed outside = {0}")
  @ValueSource(booleans = { false, true })
  void aCallTheHandlerAnswersIsRecordedOnce(final boolean observed) throws IOException {
    start(chain(observed));

    assertThat(call(HANDLE)).isEqualTo(Status.Code.OK);
    assertThat(call(START)).isEqualTo(Status.Code.OK);

    assertRecordedOnce(HANDLE, Status.Code.OK);
    assertRecordedOnce(START, Status.Code.OK);
  }

  private ServerInterceptor[] chain(final boolean observed) {
    return observed ? new ServerInterceptor[] { metrics, metrics.closeObserver() } : new ServerInterceptor[] { metrics };
  }

  /** Starts the services behind {@code chain}: gRPC runs the last interceptor first, as it does those of the plugin. */
  private void start(final ServerInterceptor... chain) throws IOException {
    final ServerCallHandler<byte[], byte[]> answer = ServerCalls.asyncUnaryCall((request, observer) -> {
      final Supplier<RuntimeException> thrown = failure;
      if (thrown != null)
        throw thrown.get();
      observer.onNext(new byte[0]);
      observer.onCompleted();
    });
    final ServerServiceDefinition test = ServerServiceDefinition.builder(SERVICE)//
        .addMethod(HANDLE, answer)//
        .addMethod(GARBLED, answer)//
        .addMethod(START, (call, headers) -> {
          final Supplier<RuntimeException> thrown = failure;
          if (thrown != null)
            throw thrown.get();
          return answer.startCall(call, headers);
        }).build();

    final ServerServiceDefinition commands = ServerServiceDefinition.builder(ArcadeDbServiceGrpc.SERVICE_NAME)//
        .addMethod(ArcadeDbServiceGrpc.getExecuteCommandMethod(), commandHandler()).build();
    final ServerServiceDefinition limited = ServerServiceDefinition.builder("arcadedb.test.Limited")//
        .addMethod(limitedCommand).build();

    final String name = "ended-call-" + UUID.randomUUID();
    server = InProcessServerBuilder.forName(name).directExecutor()//
        .addService(ServerInterceptors.intercept(test, chain))//
        .addService(ServerInterceptors.intercept(commands, chain))//
        .addService(ServerInterceptors.intercept(limited, chain)).build().start();
    channel = InProcessChannelBuilder.forName(name).directExecutor().build();
  }

  private ServerCallHandler<ExecuteCommandRequest, ExecuteCommandResponse> commandHandler() {
    return ServerCalls.asyncUnaryCall((request, observer) -> {
      observer.onNext(ExecuteCommandResponse.newBuilder().setSuccess(commandSucceeds).build());
      observer.onCompleted();
    });
  }

  /** ExecuteCommand under another service name, limited to 64 bytes by the real size limit. */
  private ServerMethodDefinition<ExecuteCommandRequest, ExecuteCommandResponse> limitedCommand() {
    final MethodDescriptor<ExecuteCommandRequest, ExecuteCommandResponse> method = ArcadeDbServiceGrpc.getExecuteCommandMethod()
        .toBuilder().setFullMethodName("arcadedb.test.Limited/Command").build();
    final ServerServiceDefinition service = GrpcRequestSizeLimit.limit(
        ServerServiceDefinition.builder("arcadedb.test.Limited").addMethod(method, commandHandler()).build(), 64);
    @SuppressWarnings("unchecked")
    final ServerMethodDefinition<ExecuteCommandRequest, ExecuteCommandResponse> limited =
        (ServerMethodDefinition<ExecuteCommandRequest, ExecuteCommandResponse>) service.getMethods().iterator().next();
    return limited;
  }

  private Status.Code call(final MethodDescriptor<byte[], byte[]> method) {
    return call(method, new byte[0]);
  }

  /** The status the client received. */
  private <ReqT, RespT> Status.Code call(final MethodDescriptor<ReqT, RespT> method, final ReqT request) {
    try {
      ClientCalls.blockingUnaryCall(channel, method, CallOptions.DEFAULT, request);
      return Status.Code.OK;
    } catch (final StatusRuntimeException e) {
      return e.getStatus().getCode();
    }
  }

  /** One request, one duration tagged {@code status} and no other, and one error with the same tag unless the call is OK. */
  private void assertRecordedOnce(final MethodDescriptor<?, ?> method, final Status.Code status) {
    assertThat(requests(method)).as("requests of %s", method.getFullMethodName()).isEqualTo(1.0);

    final Collection<Timer> durations = registry.find(GrpcMetricsInterceptor.DURATION_METER)
        .tag("method", method.getFullMethodName()).timers();
    assertThat(durations).as("a call that is no longer in flight has a duration").hasSize(1);
    final Timer duration = durations.iterator().next();
    assertThat(duration.getId().getTag("status")).as("the status the client received").isEqualTo(status.name());
    assertThat(duration.count()).isEqualTo(1L);

    final Collection<Counter> errors = errors(method);
    if (status == Status.Code.OK) {
      assertThat(errors).isEmpty();
      return;
    }
    assertThat(errors).as("a call that did not end OK is an error").hasSize(1);
    final Counter error = errors.iterator().next();
    assertThat(error.getId().getTag("status")).isEqualTo(status.name());
    assertThat(error.count()).isEqualTo(1.0);
  }

  private double requests(final MethodDescriptor<?, ?> method) {
    final Counter counter = registry.find(GrpcMetricsInterceptor.REQUESTS_METER).tag("method", method.getFullMethodName()).counter();
    return counter == null ? 0.0 : counter.count();
  }

  private long durations(final MethodDescriptor<?, ?> method, final Status.Code status) {
    final Timer timer = registry.find(GrpcMetricsInterceptor.DURATION_METER).tag("method", method.getFullMethodName())
        .tag("status", status.name()).timer();
    return timer == null ? 0L : timer.count();
  }

  private Collection<Counter> errors(final MethodDescriptor<?, ?> method) {
    return registry.find(GrpcMetricsInterceptor.ERRORS_METER).tag("method", method.getFullMethodName()).counters();
  }

  private static MethodDescriptor<byte[], byte[]> method(final String name, final MethodDescriptor.Marshaller<byte[]> request) {
    return MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
        .setFullMethodName(SERVICE + "/" + name).setRequestMarshaller(request).setResponseMarshaller(BYTES).build();
  }
}
