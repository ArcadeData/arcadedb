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

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Metrics interceptor for gRPC requests using Micrometer.
 * <p>
 * Meters are registered into the shared {@link MeterRegistry} handed in by the gRPC plugin (the
 * server's JVM-wide {@code io.micrometer.core.instrument.Metrics#globalRegistry}), so the same
 * exporters that scrape the rest of the server (Prometheus, OTLP, JMX, the Studio "Server" tab)
 * also see gRPC telemetry. Each meter carries a {@code method} tag (and, for errors/latency, a
 * {@code status} tag) instead of stuffing per-call values into call trailers, so operators can
 * slice request/error/duration by gRPC method and gRPC status code.
 * <p>
 * Every call counted in {@code grpc.requests.total} that is no longer in flight has one sample in
 * {@code grpc.request.duration}, tagged with the status its client received, and is counted in {@code grpc.errors.total} when
 * that status is not OK (issue #15953). A call ends in more ways than its handler closing it:
 * <ul>
 * <li>the transport cancels it ({@code onCancel()}): the client gave up, or its deadline passed</li>
 * <li>an exception escapes the handler. gRPC then closes the stream itself, under every call an interceptor wrapped: with
 * {@code UNKNOWN} when a listener callback threw, with the status of the exception when starting the call did</li>
 * <li>an interceptor that runs outside this one refuses it after it started - the admission gate, the request size limit,
 * the authentication of an administrative request - by closing the call it was given, which is not the one this interceptor
 * handed on</li>
 * </ul>
 * The last one is why the interceptor has two parts. This one counts the call and sits where it always did, inside the
 * authentication, so what is counted does not change: a call of the data plane refused for its credentials never reaches it.
 * {@link #closeObserver()} is registered outside every interceptor that can refuse a call. It counts nothing: it only sees the
 * status the call is really closed with, and records it if this part counted the call. The two find each other through the
 * call's {@link Context}. Without the outer part this one still records every end it can see, and tags {@code UNKNOWN} a
 * call that completed with nothing closing it through this interceptor, which is what gRPC answers when it ends one itself.
 */
class GrpcMetricsInterceptor implements ServerInterceptor {
  private static final String ARCADEDB_MESSAGE_PACKAGE = "com.arcadedb.server.grpc.";

  static final String REQUESTS_METER = "grpc.requests.total";
  static final String ERRORS_METER   = "grpc.errors.total";
  static final String DURATION_METER = "grpc.request.duration";

  /** The state of the call being served, when {@link #closeObserver()} runs outside this interceptor. */
  private static final Context.Key<CallMetrics> OBSERVED_CALL = Context.key("arcadedb-grpc-metrics");

  private final MeterRegistry     meterRegistry;
  private final ServerInterceptor closeObserver = new CloseObserver();

  GrpcMetricsInterceptor(final MeterRegistry meterRegistry) {
    this.meterRegistry = meterRegistry;
  }

  /**
   * The outer part of this interceptor, to register after (so that it runs outside) every interceptor that can close a call
   * it has already handed on. It adds no meter and counts no call.
   */
  ServerInterceptor closeObserver() {
    return closeObserver;
  }

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      final ServerCall<ReqT, RespT> call,
      final Metadata headers,
      final ServerCallHandler<ReqT, RespT> next) {

    final CallMetrics observed = OBSERVED_CALL.get();
    final CallMetrics metrics = observed != null ? observed : new CallMetrics();
    metrics.start(call.getMethodDescriptor().getFullMethodName());

    final ServerCall<ReqT, RespT> wrappedCall = new ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT>(call) {
      // The response type of a call never changes, so its "success" field is looked up once, at the first message. The
      // calls into a ServerCall are serialised by the gRPC contract, so these two need no publication of their own
      private boolean         successFieldResolved;
      private FieldDescriptor successField;

      @Override
      public void sendMessage(final RespT message) {
        // Some RPCs answer a failure in-band, with success=false in a response closed with status OK: a vetoed
        // updateRecord or deleteRecord does (issue #11054), and executeCommand used to. Without this check each of them
        // would be counted as a success. The check is not a list of message types, which went stale as soon as a second
        // one joined the set: any response whose type declares a top-level boolean "success" field and sends it false is
        // an in-band failure, so an RPC added later is covered without being listed here.
        if (!metrics.inBandFailure && message instanceof Message response && isInBandFailure(response))
          metrics.inBandFailure = true;

        super.sendMessage(message);
      }

      private boolean isInBandFailure(final Message response) {
        if (!successFieldResolved) {
          successField = successField(response);
          successFieldResolved = true;
        }
        return successField != null && !(Boolean) response.getField(successField);
      }

      @Override
      public void close(final Status status, final Metadata trailers) {
        metrics.record(status);
        super.close(status, trailers);
      }
    };

    // The outer part listens to the call and catches what starting it throws: nothing to add here
    if (observed != null)
      return next.startCall(wrappedCall, headers);

    final ServerCall.Listener<ReqT> listener;
    try {
      listener = next.startCall(wrappedCall, headers);
    } catch (final RuntimeException | Error e) {
      metrics.record(Status.fromThrowable(e));
      throw e;
    }
    return new EndOfCallListener<>(listener, metrics);
  }

  /**
   * What is known of one call. Whichever end of the call comes first records it, and only once: the handler or an interceptor
   * closing it, the transport ending it under the application ({@code onCancel()}), an exception escaping the application, or
   * its completion with none of those seen. A call this interceptor never counted is not recorded, whatever ends it.
   */
  private final class CallMetrics extends AtomicBoolean {
    private          String       methodName;
    // Non-null once the call is counted. Written last by start(), so reading it publishes the method name
    private volatile Timer.Sample sample;
    // gRPC may invoke sendMessage and close on different threads
    private volatile boolean      inBandFailure;

    /** Counts the call and starts its duration. */
    private void start(final String method) {
      Counter.builder(REQUESTS_METER)
          .description("Total number of gRPC requests")
          .tag("method", method)
          .register(meterRegistry)
          .increment();

      methodName = method;
      sample = Timer.start(meterRegistry);
    }

    /** Records the call as ended with {@code status}, unless it was not counted or has been recorded already. */
    private void record(final Status status) {
      final Timer.Sample started = sample;
      if (started == null || !compareAndSet(false, true))
        return;

      final String statusCode = status.getCode().toString();

      started.stop(Timer.builder(DURATION_METER)
          .description("gRPC request duration")
          .tag("method", methodName)
          .tag("status", statusCode)
          .register(meterRegistry));

      if (!status.isOk() || inBandFailure)
        Counter.builder(ERRORS_METER)
            .description("Total number of gRPC errors")
            .tag("method", methodName)
            .tag("status", statusCode)
            .register(meterRegistry)
            .increment();
    }
  }

  /**
   * Sees the status a call is really closed with, whichever interceptor or handler closes it, and listens to it from outside
   * all of them. It records the call only if the interceptor it belongs to counted it.
   */
  private final class CloseObserver implements ServerInterceptor {
    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
        final ServerCallHandler<ReqT, RespT> next) {
      final CallMetrics metrics = new CallMetrics();
      final ServerCall<ReqT, RespT> observedCall = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
        @Override
        public void close(final Status status, final Metadata trailers) {
          metrics.record(status);
          super.close(status, trailers);
        }
      };

      final ServerCall.Listener<ReqT> listener;
      try {
        listener = Contexts.interceptCall(Context.current().withValue(OBSERVED_CALL, metrics), observedCall, headers, next);
      } catch (final RuntimeException | Error e) {
        metrics.record(Status.fromThrowable(e));
        throw e;
      }
      return new EndOfCallListener<>(listener, metrics);
    }
  }

  /**
   * Records the ends of a call that no {@code close()} of the application announces.
   * <p>
   * An exception that escapes {@code onMessage}, {@code onHalfClose} or {@code onReady} makes gRPC close the stream with
   * {@code UNKNOWN} ("Application error processing RPC"), whatever the exception is. It is recorded where it is caught rather
   * than when the call completes, so that a cancellation that follows does not tag it {@code CANCELLED}.
   */
  private static final class EndOfCallListener<ReqT> extends ForwardingServerCallListener.SimpleForwardingServerCallListener<ReqT> {
    private final CallMetrics metrics;

    private EndOfCallListener(final ServerCall.Listener<ReqT> delegate, final CallMetrics metrics) {
      super(delegate);
      this.metrics = metrics;
    }

    @Override
    public void onMessage(final ReqT message) {
      try {
        super.onMessage(message);
      } catch (final RuntimeException | Error e) {
        metrics.record(Status.UNKNOWN);
        throw e;
      }
    }

    @Override
    public void onHalfClose() {
      try {
        super.onHalfClose();
      } catch (final RuntimeException | Error e) {
        metrics.record(Status.UNKNOWN);
        throw e;
      }
    }

    @Override
    public void onReady() {
      try {
        super.onReady();
      } catch (final RuntimeException | Error e) {
        metrics.record(Status.UNKNOWN);
        throw e;
      }
    }

    // A call the client cancelled, or whose deadline passed, may never be closed by the application - the handlers of
    // ArcadeDbGrpcService return without answering once they see the cancel, and one still waiting has nothing to close
    @Override
    public void onCancel() {
      try {
        metrics.record(cancellationStatus());
      } finally {
        super.onCancel();
      }
    }

    // The call completed and nothing that closed it was seen: gRPC closed the stream itself, as it does for a request it
    // could not parse, and answered UNKNOWN
    @Override
    public void onComplete() {
      try {
        super.onComplete();
      } finally {
        metrics.record(Status.UNKNOWN);
      }
    }
  }

  /**
   * The status a call the transport ended is recorded with: {@code DEADLINE_EXCEEDED} when its deadline passed, {@code CANCELLED}
   * for everything else (the client gave up, the connection dropped). {@code onCancel()} carries no status, but gRPC runs it inside
   * the call's {@link Context}, which the server cancels with the reason. Only these two codes are told apart, so a dropped
   * connection is not tagged with whatever its I/O error maps to.
   */
  private static Status cancellationStatus() {
    final Status status = Contexts.statusFromCancelled(Context.current());
    return status != null && status.getCode() == Status.Code.DEADLINE_EXCEEDED ? Status.DEADLINE_EXCEEDED : Status.CANCELLED;
  }

  /**
   * The top-level, non-repeated boolean {@code success} field of {@code response}'s type, or {@code null} when it has none. Only the
   * ArcadeDB messages are inspected: {@code getDescriptorForType()} makes protobuf build the message's field-accessor table
   * reflectively, which the native image registers for the ArcadeDB messages only, so asking a foreign response (the gRPC reflection
   * or health services') failed the RPC there with "Generated message class ... missing method".
   */
  static FieldDescriptor successField(final Message response) {
    if (!(response instanceof DynamicMessage) && !response.getClass().getName().startsWith(ARCADEDB_MESSAGE_PACKAGE))
      return null;
    final FieldDescriptor field = response.getDescriptorForType().findFieldByName("success");
    return field != null && !field.isRepeated() && field.getJavaType() == FieldDescriptor.JavaType.BOOLEAN ? field : null;
  }

  /**
   * Current value of the gRPC error counter, summed across all method/status tags. Exposed for
   * testing so that error accounting (including in-band command failures reported as
   * ExecuteCommandResponse.success=false) can be verified without reflection.
   */
  double getErrorCount() {
    return meterRegistry.find(ERRORS_METER).counters().stream().mapToDouble(Counter::count).sum();
  }

  /**
   * Current value of the gRPC request counter, summed across all method tags. Exposed for testing.
   */
  double getRequestCount() {
    return meterRegistry.find(REQUESTS_METER).counters().stream().mapToDouble(Counter::count).sum();
  }
}
