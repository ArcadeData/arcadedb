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

import com.arcadedb.server.grpc.GrpcUnauthenticatedCallLimit.Limits;
import com.arcadedb.server.grpc.GrpcUnauthenticatedCallLimit.Slots;
import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerStreamTracer;
import io.grpc.Status;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.reflection.v1alpha.ServerReflectionGrpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;

import static com.arcadedb.server.grpc.GrpcUnauthenticatedCallLimit.MAX_RECEIVED_BYTES;
import static com.arcadedb.server.grpc.GrpcUnauthenticatedCallLimit.PIECE_BYTES;
import static com.arcadedb.server.grpc.GrpcUnauthenticatedCallLimit.SMALL_REQUEST_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link GrpcUnauthenticatedCallLimit} without a transport: how the slots are shared between clients and groups of calls, how a
 * request is measured while it arrives, and that a slot goes back once.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GrpcUnauthenticatedCallLimitTest {
  private static final MethodDescriptor<?, ?> PING       = ArcadeDbAdminServiceGrpc.getPingMethod();
  private static final MethodDescriptor<?, ?> CHECK      = HealthGrpc.getCheckMethod();
  private static final MethodDescriptor<?, ?> WATCH      = HealthGrpc.getWatchMethod();
  private static final MethodDescriptor<?, ?> REFLECTION = ServerReflectionGrpc.getServerReflectionInfoMethod();

  private final GrpcUnauthenticatedCallLimit limit = new GrpcUnauthenticatedCallLimit(
      new Limits(new Slots(4, 2, 1), new Slots(4, 2, 0), new Slots(2, 1, 0), new Slots(4, 2, 1), 600_000L));

  @AfterEach
  void close() {
    limit.close();
  }

  @Test
  void oneClientDoesNotTakeTheSlotsOfTheOthers() {
    final TestCall<?, ?> first = start(PING, "10.0.0.1");
    start(PING, "10.0.0.1");

    assertThat(start(PING, "10.0.0.1").status.getCode()).as("a third call of the same client").isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(start(PING, "10.0.0.2").status).as("a call of another client").isNull();
    assertThat(start(PING, "10.0.0.3").status).isNull();
    assertThat(start(PING, "10.0.0.4").status.getCode()).as("no slot left").isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(limit.openCalls(PING.getFullMethodName())).isEqualTo(4);

    first.listener.onCancel();
    assertThat(start(PING, "10.0.0.4").status).as("a slot went back").isNull();
  }

  @Test
  void theHostsOfAnIPv6NetworkAreOneClient() {
    start(CHECK, "2001:db8:1:2::1");
    start(CHECK, "2001:db8:1:2::2");

    assertThat(start(CHECK, "2001:db8:1:2:ffff::3").status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(start(CHECK, "2001:db8:1:3::1").status).isNull();
  }

  @Test
  void eachGroupOfCallsHasItsOwnSlots() {
    start(PING, "10.0.0.1");
    start(PING, "10.0.0.1");
    start(REFLECTION, "10.0.0.1");
    start(REFLECTION, "10.0.0.1");
    assertThat(start(REFLECTION, "10.0.0.1").status).isNotNull();

    assertThat(start(CHECK, "10.0.0.1").status).isNull();
    assertThat(start(ArcadeDbAdminServiceGrpc.getReadyMethod(), "10.0.0.1").status).isNull();
  }

  @Test
  void aWatchTakesASlotOfTheWatchesOnceItsRequestIsComplete() {
    final TestCall<?, ?> watch = start(WATCH, "10.0.0.1");
    assertThat(limit.pendingWatches()).isEqualTo(1);
    assertThat(open(WATCH)).isZero();

    watch.listener.onHalfClose();
    assertThat(limit.pendingWatches()).isZero();
    assertThat(open(WATCH)).isEqualTo(1);
    assertThat(watch.halfClosed).isTrue();

    // one watch for each client here: refused when its request is complete, and never handed to its handler
    final TestCall<?, ?> second = start(WATCH, "10.0.0.1");
    second.listener.onHalfClose();
    assertThat(second.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(second.halfClosed).isFalse();
    second.listener.onComplete();
    assertThat(limit.pendingWatches()).isZero();

    watch.listener.onCancel();
    assertThat(open(WATCH)).isZero();
  }

  @Test
  void watchesThatSendNoRequestRefuseNoProbe() {
    start(WATCH, "10.0.0.1");
    start(WATCH, "10.0.0.1");
    assertThat(start(WATCH, "10.0.0.1").status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(open(CHECK)).isZero();
    assertThat(start(CHECK, "10.0.0.1").status).isNull();
    assertThat(start(CHECK, "10.0.0.1").status).isNull();
  }

  @Test
  void aReflectionStreamKeepsItsTurnForALargeRequestOnlyUntilItIsHandled() {
    final TestCall<?, ?> stream = start(REFLECTION, "10.0.0.1");
    stream.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    final TestCall<?, ?> refused = start(REFLECTION, "10.0.0.2");
    refused.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    assertThat(refused.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

    stream.tracer.inboundMessageRead(0, -1, -1);
    stream.listener.onMessage(null);
    assertThat(open(REFLECTION)).as("the streams still hold their slots").isEqualTo(2);
    final TestCall<?, ?> other = start(REFLECTION, "10.0.0.3");
    other.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    assertThat(other.status).isNull();

    // the turn went back once: the stream has to wait for another one
    stream.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    assertThat(stream.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void aHealthCallKeepsItsTurnForALargeRequestUntilItIsAnswered() {
    try (final GrpcUnauthenticatedCallLimit oneLarge = new GrpcUnauthenticatedCallLimit(
        new Limits(new Slots(4, 2, 1), new Slots(4, 2, 1), new Slots(4, 2, 0), new Slots(4, 2, 1), 600_000L))) {
      for (final MethodDescriptor<?, ?> method : List.of(CHECK, WATCH)) {
        // its message is held until the client says the request is complete
        final TestCall<?, ?> first = new TestCall<>(method, "10.0.0.1");
        first.start(oneLarge);
        first.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
        first.tracer.inboundMessageRead(0, -1, -1);
        first.listener.onMessage(null);

        final TestCall<?, ?> refused = new TestCall<>(method, "10.0.0.2");
        refused.start(oneLarge);
        refused.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
        assertThat(refused.status.getCode()).as(method.getFullMethodName()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

        first.listener.onHalfClose();
        first.handlerCall.close(Status.OK, new Metadata());
        final TestCall<?, ?> next = new TestCall<>(method, "10.0.0.3");
        next.start(oneLarge);
        next.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
        assertThat(next.status).as(method.getFullMethodName()).isNull();
      }
    }
  }

  @Test
  void theNextRequestOfAReflectionStreamKeepsItsOwnTurn() {
    final TestCall<?, ?> stream = new TestCall<>(REFLECTION, "10.0.0.1");
    stream.start(limit);
    stream.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    stream.tracer.inboundMessageRead(0, -1, -1);
    // the handler asks for the next request, which starts to arrive before the handler returns
    stream.onMessage = () -> stream.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    stream.listener.onMessage(null);

    final TestCall<?, ?> other = start(REFLECTION, "10.0.0.2");
    other.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    assertThat(other.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    stream.tracer.inboundWireSize(1);
    assertThat(stream.status).isNull();
  }

  @Test
  void aCallThatStartsWhileTheServerStopsKeepsNoSlot() {
    limit.close();
    assertThat(start(PING, "10.0.0.1").status.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(open(PING)).isZero();
  }

  @Test
  void aSlotGoesBackOnce() {
    final TestCall<?, ?> kept = start(PING, "10.0.0.1");
    final TestCall<?, ?> call = start(PING, "10.0.0.1");
    call.listener.onMessage(null);
    assertThat(open(PING)).as("given back once the request was judged").isEqualTo(1);

    call.listener.onHalfClose();
    call.handlerCall.close(Status.OK, new Metadata());
    call.listener.onComplete();
    assertThat(open(PING)).as("the slot of the other call is still held").isEqualTo(1);
    kept.listener.onCancel();
    assertThat(open(PING)).isZero();
  }

  @Test
  void aSlotGoesBackWhenTheHandlerFails() {
    final TestCall<?, ?> call = new TestCall<>(PING, "10.0.0.1");
    call.failure = new IllegalStateException("the handler failed");
    assertThatThrownBy(() -> call.start(limit)).isSameAs(call.failure);
    assertThat(open(PING)).isZero();
  }

  @Test
  void aRequestThatGrowsPastTheMaximumEndsItsCall() {
    final TestCall<?, ?> call = start(PING, "10.0.0.1");
    for (int size = 0; size + 16384 + PIECE_BYTES <= MAX_RECEIVED_BYTES; size += 16384 + PIECE_BYTES)
      call.tracer.inboundWireSize(16384);
    assertThat(call.status).as("within the maximum").isNull();

    call.tracer.inboundWireSize(16384);
    assertThat(call.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(open(PING)).as("held until the call is over").isEqualTo(1);

    // what was already on its way is not handed on, and what the handler still sends is dropped
    call.listener.onMessage(null);
    call.listener.onHalfClose();
    assertThat(call.messages).isZero();
    assertThat(call.halfClosed).isFalse();
    call.handlerCall.sendHeaders(new Metadata());
    call.handlerCall.close(Status.INTERNAL, new Metadata());
    assertThat(call.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(call.sent).isZero();

    call.listener.onComplete();
    assertThat(open(PING)).isZero();
  }

  @Test
  void aRequestInManySmallPiecesCountsForWhatThePiecesTake() {
    final TestCall<?, ?> call = start(CHECK, "10.0.0.1");
    for (int i = 0; i < SMALL_REQUEST_BYTES / PIECE_BYTES; i++)
      call.tracer.inboundWireSize(1);
    assertThat(call.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void onlySomeRequestsCanBeLargeAtTheSameTime() {
    final TestCall<?, ?> large = start(PING, "10.0.0.1");
    large.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    assertThat(large.status).isNull();

    final TestCall<?, ?> small = start(PING, "10.0.0.2");
    small.tracer.inboundWireSize(SMALL_REQUEST_BYTES - PIECE_BYTES);
    assertThat(small.status).as("a small request needs no turn").isNull();

    final TestCall<?, ?> second = start(PING, "10.0.0.2");
    second.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    assertThat(second.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

    large.listener.onMessage(null);
    final TestCall<?, ?> third = start(PING, "10.0.0.1");
    third.tracer.inboundWireSize(SMALL_REQUEST_BYTES);
    assertThat(third.status).as("the first large request is over").isNull();
  }

  @Test
  void whatAKnownUserSendsIsNotMeasured() {
    final TestCall<?, ?> call = start(PING, "10.0.0.1");
    call.listener.onMessage(null);
    call.tracer.inboundWireSize(MAX_RECEIVED_BYTES);
    assertThat(call.status).isNull();
  }

  @Test
  void eachRequestOfAReflectionStreamIsMeasuredOnItsOwn() {
    final TestCall<?, ?> stream = start(REFLECTION, "10.0.0.1");
    for (int i = 0; i < 10; i++) {
      stream.tracer.inboundWireSize(MAX_RECEIVED_BYTES / 4);
      stream.tracer.inboundMessageRead(i, -1, -1);
      stream.listener.onMessage(null);
    }
    assertThat(stream.status).isNull();
    assertThat(stream.messages).isEqualTo(10);

    stream.tracer.inboundWireSize(MAX_RECEIVED_BYTES);
    assertThat(stream.status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  /** The services themselves say which methods there are, so one added to them is limited or this test is red. */
  @Test
  void everyMethodOfTheseServicesIsLimitedAndNoneOfTheDataPlane() {
    final ServerStreamTracer notLimited = tracer(ArcadeDbServiceGrpc.getExecuteQueryMethod().getFullMethodName());

    final List<MethodDescriptor<?, ?>> limited = new ArrayList<>(ArcadeDbAdminServiceGrpc.getServiceDescriptor().getMethods());
    limited.addAll(HealthGrpc.getServiceDescriptor().getMethods());
    limited.addAll(ServerReflectionGrpc.getServiceDescriptor().getMethods());
    limited.addAll(io.grpc.reflection.v1.ServerReflectionGrpc.getServiceDescriptor().getMethods());
    assertThat(limited).as("the services still have the methods this test is about").contains(PING, CHECK, WATCH, REFLECTION);
    for (final MethodDescriptor<?, ?> method : limited)
      assertThat(tracer(method.getFullMethodName())).as(method.getFullMethodName()).isNotSameAs(notLimited);

    assertThat(ArcadeDbServiceGrpc.getServiceDescriptor().getMethods()).isNotEmpty().allSatisfy(
        method -> assertThat(tracer(method.getFullMethodName())).as(method.getFullMethodName()).isSameAs(notLimited));
  }

  private ServerStreamTracer tracer(final String method) {
    return limit.tracerFactory().newServerStreamTracer(method, new Metadata());
  }

  private int open(final MethodDescriptor<?, ?> method) {
    return limit.openCalls(method.getFullMethodName());
  }

  private TestCall<?, ?> start(final MethodDescriptor<?, ?> method, final String address) {
    final TestCall<?, ?> call = new TestCall<>(method, address);
    call.start(limit);
    return call;
  }

  /** A call as the transport sees it, whose handler only counts what reaches it. */
  private static final class TestCall<ReqT, RespT> extends ServerCall<ReqT, RespT> {
    private final MethodDescriptor<ReqT, RespT> method;
    private final Attributes                    attributes;
    private       ServerStreamTracer            tracer;
    private       Listener<ReqT>                listener;
    private       ServerCall<ReqT, RespT>       handlerCall;
    private       RuntimeException              failure;
    private       Runnable                      onMessage = () -> {
    };
    private       Status                        status;
    private       int                           messages;
    private       int                           sent;
    private       boolean                       halfClosed;

    private TestCall(final MethodDescriptor<ReqT, RespT> method, final String address) {
      this.method = method;
      this.attributes = Attributes.newBuilder().set(Grpc.TRANSPORT_ATTR_REMOTE_ADDR, new InetSocketAddress(address, 1234)).build();
    }

    private void start(final GrpcUnauthenticatedCallLimit limit) {
      tracer = limit.tracerFactory().newServerStreamTracer(method.getFullMethodName(), new Metadata());
      final ServerCallHandler<ReqT, RespT> handler = (call, headers) -> {
        if (failure != null)
          throw failure;
        handlerCall = call;
        return new Listener<>() {
          @Override
          public void onMessage(final ReqT message) {
            messages++;
            onMessage.run();
          }

          @Override
          public void onHalfClose() {
            halfClosed = true;
          }
        };
      };
      tracer.filterContext(Context.ROOT).run(() -> listener = limit.interceptCall(this, new Metadata(), handler));
    }

    @Override
    public void request(final int numMessages) {
    }

    @Override
    public void sendHeaders(final Metadata headers) {
      sent++;
    }

    @Override
    public void sendMessage(final RespT message) {
      sent++;
    }

    @Override
    public void close(final Status status, final Metadata trailers) {
      assertThat(this.status).as("a call is closed once").isNull();
      this.status = status;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public Attributes getAttributes() {
      return attributes;
    }

    @Override
    public MethodDescriptor<ReqT, RespT> getMethodDescriptor() {
      return method;
    }
  }
}
