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
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

// Regression: #11061
/**
 * Issue #11061: everything {@link GrpcAdmissionInterceptor} does after admitting a call - listing it in the running
 * statements, watching its Context for a cancellation - runs inside the {@code try} whose {@code finally} gives the slot
 * back. Both used to run before it, so a failure there escaped {@code onHalfClose} with the slot held: gRPC then closes
 * the raw call, not the {@code AdmittedCall} whose {@code close()} is the other release point, and the slot stayed taken
 * for the life of the process. An interceptor built without a server (which keeps no registry) was that failure:
 * {@code register()} dereferenced the server unguarded while the rest of the class guards it.
 * <p>
 * The guard makes that failure impossible, so it cannot also pin the ordering (issue #11210): the second case fails between
 * the admission and the handler for a reason the guard does not cover, and goes red when the registration is moved back
 * above the {@code try}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GrpcAdmissionInterceptorTest {
  private static final BooleanSupplier NEVER = () -> false;

  private final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();

  @BeforeEach
  void gateWithOneSlotAndNoQueue() {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);
  }

  @AfterEach
  void restoreGate() {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
  }

  @Test
  void aCallAdmittedWithoutAServerIsServedAndGivesItsSlotBack() throws Exception {
    // Each call on a thread of its own: a thread that holds a slot shares it with the next call it admits, which would hide a
    // slot left behind
    for (int i = 0; i < 3; i++) {
      final RecordingCall call = new RecordingCall();
      CompletableFuture.runAsync(() -> {
        final ServerCall.Listener<ExecuteQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call,
            new Metadata(), (c, h) -> new ServerCall.Listener<ExecuteQueryRequest>() {
              @Override
              public void onHalfClose() {
                c.sendMessage(ExecuteQueryResponse.getDefaultInstance());
                c.close(Status.OK, new Metadata());
              }
            });
        listener.onMessage(ExecuteQueryRequest.getDefaultInstance());
        listener.onHalfClose();
      }).get(30, TimeUnit.SECONDS);

      assertThat(call.status).as("call %d", i).isNotNull();
      assertThat(call.status.getCode()).as("call %d was refused by a slot left behind", i).isEqualTo(Status.Code.OK);
      assertThat(gate.getRunning()).as("slots held after call %d", i).isZero();
    }
  }

  /**
   * The ordering itself (issue #11210): a failure between the admission and the handler that the null guard does not cover.
   * The call's transport fails when the interceptor reads the peer it lists the call with, so the failure escapes
   * {@code onHalfClose} before the handler runs and nothing ever closes the {@code AdmittedCall}. Only the {@code finally}
   * around the registration gives the slot back: with the registration moved back above the {@code try}, the slot stays
   * taken and every later call is refused.
   */
  @Test
  void aCallThatFailsBetweenAdmissionAndItsHandlerGivesItsSlotBack() throws Exception {
    for (int i = 0; i < 3; i++) {
      final RecordingCall call = new RecordingCall(true);
      final boolean[] served = { false };
      final CompletableFuture<Void> attempt = CompletableFuture.runAsync(() -> {
        final ServerCall.Listener<ExecuteQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call,
            new Metadata(), (c, h) -> new ServerCall.Listener<ExecuteQueryRequest>() {
              @Override
              public void onHalfClose() {
                served[0] = true;
                c.close(Status.OK, new Metadata());
              }
            });
        listener.onMessage(ExecuteQueryRequest.getDefaultInstance());
        listener.onHalfClose();
      });

      assertThatThrownBy(() -> attempt.get(30, TimeUnit.SECONDS)).as("call %d", i).isInstanceOf(ExecutionException.class)
          .cause().isInstanceOf(IllegalStateException.class).hasMessageContaining(RecordingCall.TRANSPORT_FAILURE);
      assertThat(call.status).as("call %d was refused by a slot left behind", i).isNull();
      assertThat(served[0]).as("call %d never reached its handler", i).isFalse();
      assertThat(gate.getRunning()).as("slots held after call %d", i).isZero();
    }

    // And the gate still admits: the next sound call is served
    final RecordingCall next = new RecordingCall(false);
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<ExecuteQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(next,
          new Metadata(), (c, h) -> new ServerCall.Listener<ExecuteQueryRequest>() {
            @Override
            public void onHalfClose() {
              c.close(Status.OK, new Metadata());
            }
          });
      listener.onMessage(ExecuteQueryRequest.getDefaultInstance());
      listener.onHalfClose();
    }).get(30, TimeUnit.SECONDS);
    assertThat(next.status.getCode()).isEqualTo(Status.Code.OK);
    assertThat(gate.getRunning()).isZero();
  }

  /**
   * A server-streaming handler gives its slot back while it waits for its client and takes one again to produce more: the
   * slot is free for another thread in between, and is back once the call is closed.
   */
  @Test
  void aStreamGivesItsSlotBackWhileItWaitsForItsClientAndTakesOneAgain() throws Exception {
    final StreamCall call = new StreamCall();
    final AtomicReference<String> observed = new AtomicReference<>();
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<StreamQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call, new Metadata(),
          (c, h) -> new ServerCall.Listener<StreamQueryRequest>() {
            @Override
            public void onHalfClose() {
              final GrpcAdmissionInterceptor.CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();
              final int running = gate.getRunning();

              admission.giveBack();
              admission.giveBack();
              final int waiting = gate.getRunning();
              final boolean othersServed = anotherThreadIsAdmitted();

              admission.admitAgain(NEVER);
              admission.admitAgain(NEVER);
              final int again = gate.getRunning();
              final boolean othersRefused = !anotherThreadIsAdmitted();

              admission.giveBack();
              admission.admitAgain(NEVER);
              c.close(Status.OK, new Metadata());
              observed.set(running + "," + waiting + "," + othersServed + "," + again + "," + othersRefused + "," + call.runningWhenClosed);
            }
          });
      listener.onMessage(StreamQueryRequest.getDefaultInstance());
      listener.onHalfClose();
    }).get(30, TimeUnit.SECONDS);

    assertThat(observed.get()).as("slots held: admitted, waiting, another thread served, again, another thread refused, closed")
        .isEqualTo("1,0,true,1,true,0");
    assertThat(call.status.getCode()).isEqualTo(Status.Code.OK);
    assertThat(gate.getRunning()).isZero();
  }

  /** Another request holds the only slot when the stream asks for one again: it is refused, and holds nothing of its own. */
  @Test
  void aStreamRefusedItsSlotAgainFailsWithNothingHeld() throws Exception {
    final StreamCall call = new StreamCall();
    final AtomicReference<Boolean> admittedAgain = new AtomicReference<>();
    final AtomicReference<Throwable> refusal = new AtomicReference<>();
    final AtomicInteger runningWhenRefused = new AtomicInteger(-1);
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<StreamQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call, new Metadata(),
          (c, h) -> new ServerCall.Listener<StreamQueryRequest>() {
            @Override
            public void onHalfClose() {
              final GrpcAdmissionInterceptor.CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();
              admission.giveBack();
              try (final QueryAdmissionGate.Ticket ignored = holdTheSlotOnAnotherThread()) {
                admittedAgain.set(admission.admitAgain(NEVER));
                refusal.set(admission.refusal());
                runningWhenRefused.set(gate.getRunning());
              }
              c.close(Status.ABORTED, new Metadata());
            }
          });
      listener.onMessage(StreamQueryRequest.getDefaultInstance());
      listener.onHalfClose();
    }).get(30, TimeUnit.SECONDS);

    assertThat(admittedAgain.get()).isFalse();
    assertThat(refusal.get()).isInstanceOf(QueryAdmissionException.class);
    assertThat(runningWhenRefused.get()).as("the slot of the other request only").isEqualTo(1);
    assertThat(gate.getRunning()).isZero();
  }

  /**
   * Work of the stream's transaction queued behind it belongs to calls that hold a slot of their own while they wait for the
   * stream to end: the stream takes a slot only if one is free at once, and does not queue for one of theirs. The hang detector
   * is the test's only clock: a stream that queued would wait for the 30 s of the queue.
   */
  @Test
  @Timeout(20)
  void aStreamWithWorkQueuedBehindItTakesASlotOnlyIfOneIsFree() throws Exception {
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(30_000L);
    final StreamCall call = new StreamCall();
    final AtomicReference<Boolean> whileHeld = new AtomicReference<>();
    final AtomicReference<Boolean> whileFree = new AtomicReference<>();
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<StreamQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call, new Metadata(),
          (c, h) -> new ServerCall.Listener<StreamQueryRequest>() {
            @Override
            public void onHalfClose() {
              final GrpcAdmissionInterceptor.CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();
              admission.waitedForBy(() -> true);
              admission.giveBack();
              try (final QueryAdmissionGate.Ticket ignored = holdTheSlotOnAnotherThread()) {
                whileHeld.set(admission.admitAgain(NEVER));
              }
              whileFree.set(admission.admitAgain(NEVER));
              c.close(Status.OK, new Metadata());
            }
          });
      listener.onMessage(StreamQueryRequest.getDefaultInstance());
      listener.onHalfClose();
    }).get(15, TimeUnit.SECONDS);

    assertThat(whileHeld.get()).as("no wait for the slot another request holds").isFalse();
    assertThat(whileFree.get()).as("a free slot is taken").isTrue();
    assertThat(gate.getRunning()).isZero();
  }

  /**
   * The call is closed while the stream waits in the queue for a slot: the slot it is given afterwards has nobody to close it
   * but the stream itself, and goes straight back.
   */
  @Test
  void aSlotGrantedToAStreamWhoseCallWasClosedGoesBack() throws Exception {
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(30_000L);
    final StreamCall call = new StreamCall();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<StreamQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call, new Metadata(),
          (c, h) -> new ServerCall.Listener<StreamQueryRequest>() {
            @Override
            public void onHalfClose() {
              final GrpcAdmissionInterceptor.CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();
              admission.giveBack();
              // Another request takes the slot, and the stream queues for it
              final QueryAdmissionGate.Ticket occupant = holdTheSlotOnAnotherThread();
              new Thread(() -> {
                // The call is closed from another thread while the stream waits in the queue, and only then does the slot go to it
                await().atMost(Duration.ofSeconds(20)).until(() -> gate.getQueued() == 1);
                c.close(Status.CANCELLED, new Metadata());
                occupant.close();
              }, "closer").start();
              try {
                admission.admitAgain(NEVER);
              } catch (final RuntimeException e) {
                failure.set(e);
              }
            }
          });
      listener.onMessage(StreamQueryRequest.getDefaultInstance());
      listener.onHalfClose();
    }).get(30, TimeUnit.SECONDS);

    assertThat(failure.get()).isNull();
    assertThat(call.status.getCode()).isEqualTo(Status.Code.CANCELLED);
    assertThat(gate.getRunning()).as("a slot granted after the call was closed").isZero();
  }

  /**
   * The client cancels the call while the stream waits in the queue for a slot: the wait ends at once, the stream is not
   * refused, there being nobody to answer, and it holds nothing. The queue's own timeout is the test's longest wait.
   */
  @Test
  @Timeout(20)
  void aStreamWhoseClientCancelledLeavesTheQueueWithoutBeingRefused() throws Exception {
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(600_000L);
    final StreamCall call = new StreamCall();
    final AtomicBoolean cancelled = new AtomicBoolean();
    final AtomicReference<Boolean> admittedAgain = new AtomicReference<>();
    final AtomicReference<Throwable> refusal = new AtomicReference<>();
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<StreamQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call, new Metadata(),
          (c, h) -> new ServerCall.Listener<StreamQueryRequest>() {
            @Override
            public void onHalfClose() {
              final GrpcAdmissionInterceptor.CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();
              admission.giveBack();
              // Another request takes the slot, and the stream queues for it until its client cancels
              try (final QueryAdmissionGate.Ticket ignored = holdTheSlotOnAnotherThread()) {
                new Thread(() -> {
                  await().atMost(Duration.ofSeconds(15)).until(() -> gate.getQueued() == 1);
                  cancelled.set(true);
                }, "canceller").start();
                admittedAgain.set(admission.admitAgain(cancelled::get));
                refusal.set(admission.refusal());
              }
              c.close(Status.CANCELLED, new Metadata());
            }
          });
      listener.onMessage(StreamQueryRequest.getDefaultInstance());
      listener.onHalfClose();
    }).get(15, TimeUnit.SECONDS);

    assertThat(admittedAgain.get()).isFalse();
    assertThat(refusal.get()).as("a cancelled call is not refused").isNull();
    assertThat(gate.getQueued()).isZero();
    assertThat(gate.getRunning()).isZero();
  }

  @Test
  void aHandlerOutsideAnAdmittedStreamHoldsNothingAndTakesNothing() throws Exception {
    // A thread of its own: a thread that holds a slot shares it with what it admits next
    CompletableFuture.runAsync(() -> {
      final GrpcAdmissionInterceptor.CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();
      assertThat(admission).isSameAs(GrpcAdmissionInterceptor.CallAdmission.NONE);
      admission.giveBack();
      admission.admitAgain(NEVER);
      assertThat(gate.getRunning()).isZero();
    }).get(30, TimeUnit.SECONDS);
  }

  /**
   * The interceptors after this one derive a Context of their own and attach it for every callback, over whatever was attached
   * before: the admission has to be in the Context they derive from, not in one this interceptor attaches around its own callback.
   */
  @Test
  void aStreamHandlerBehindAnotherInterceptorFindsItsAdmission() throws Exception {
    final Context.Key<String> other = Context.key("another-interceptor");
    final StreamCall call = new StreamCall();
    final AtomicReference<GrpcAdmissionInterceptor.CallAdmission> found = new AtomicReference<>();
    final AtomicReference<String> otherValue = new AtomicReference<>();
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<StreamQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(call, new Metadata(),
          (c, h) -> Contexts.interceptCall(Context.current().withValue(other, "derived"), c, h, (c2, h2) -> new ServerCall.Listener<StreamQueryRequest>() {
            @Override
            public void onHalfClose() {
              found.set(GrpcAdmissionInterceptor.currentAdmission());
              otherValue.set(other.get());
              GrpcAdmissionInterceptor.currentAdmission().giveBack();
              c2.close(Status.OK, new Metadata());
            }
          }));
      listener.onMessage(StreamQueryRequest.getDefaultInstance());
      listener.onHalfClose();
    }).get(30, TimeUnit.SECONDS);

    assertThat(found.get()).as("the handler sees the admission of its call").isNotNull()
        .isNotSameAs(GrpcAdmissionInterceptor.CallAdmission.NONE);
    assertThat(otherValue.get()).isEqualTo("derived");
    assertThat(call.runningWhenClosed).as("the slot given back before the call was closed").isZero();
    assertThat(gate.getRunning()).isZero();
  }

  @Test
  void theAdmissionIsPublishedOnlyToTheHandlerOfAStream() throws Exception {
    final AtomicReference<GrpcAdmissionInterceptor.CallAdmission> unary = new AtomicReference<>();
    final AtomicReference<GrpcAdmissionInterceptor.CallAdmission> afterwards = new AtomicReference<>();
    final StreamCall call = new StreamCall();
    CompletableFuture.runAsync(() -> {
      final ServerCall.Listener<ExecuteQueryRequest> listener = new GrpcAdmissionInterceptor(null).interceptCall(new RecordingCall(),
          new Metadata(), (c, h) -> new ServerCall.Listener<ExecuteQueryRequest>() {
            @Override
            public void onHalfClose() {
              unary.set(GrpcAdmissionInterceptor.currentAdmission());
              c.close(Status.OK, new Metadata());
            }
          });
      listener.onMessage(ExecuteQueryRequest.getDefaultInstance());
      listener.onHalfClose();

      final ServerCall.Listener<StreamQueryRequest> stream = new GrpcAdmissionInterceptor(null).interceptCall(call, new Metadata(),
          (c, h) -> new ServerCall.Listener<StreamQueryRequest>() {
            @Override
            public void onHalfClose() {
              c.close(Status.OK, new Metadata());
            }
          });
      stream.onMessage(StreamQueryRequest.getDefaultInstance());
      stream.onHalfClose();
      afterwards.set(GrpcAdmissionInterceptor.currentAdmission());
    }).get(30, TimeUnit.SECONDS);

    assertThat(unary.get()).as("a unary handler has nothing to give back while it waits").isSameAs(
        GrpcAdmissionInterceptor.CallAdmission.NONE);
    assertThat(afterwards.get()).as("the admission does not outlive the handler on its thread").isSameAs(
        GrpcAdmissionInterceptor.CallAdmission.NONE);
  }

  private boolean anotherThreadIsAdmitted() {
    return onAnotherThread(() -> {
      try (final QueryAdmissionGate.Ticket ignored = gate.admit(0)) {
        return true;
      } catch (final QueryAdmissionException e) {
        return false;
      }
    });
  }

  /** Takes the slot as another request does, on a thread of its own: a thread that holds a slot shares it with what it admits. */
  private QueryAdmissionGate.Ticket holdTheSlotOnAnotherThread() {
    return onAnotherThread(() -> gate.admit(0));
  }

  /**
   * On a new thread, not on one of the common pool: a thread of the pool that waits for the result runs the task itself, on
   * the very thread whose slot the test looks at.
   */
  private static <T> T onAnotherThread(final Supplier<T> action) {
    final AtomicReference<T> result = new AtomicReference<>();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      try {
        result.set(action.get());
      } catch (final Throwable t) {
        failure.set(t);
      }
    }, "another-request");
    thread.start();
    try {
      thread.join(30_000);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
    if (failure.get() != null)
      throw new IllegalStateException(failure.get());
    return result.get();
  }

  private static final class StreamCall extends ServerCall<StreamQueryRequest, QueryResult> {
    private volatile Status status;
    private volatile int    runningWhenClosed = -1;

    @Override
    public void request(final int numMessages) {
    }

    @Override
    public void sendHeaders(final Metadata headers) {
    }

    @Override
    public void sendMessage(final QueryResult message) {
    }

    @Override
    public void close(final Status status, final Metadata trailers) {
      runningWhenClosed = QueryAdmissionGate.getInstance().getRunning();
      this.status = status;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public MethodDescriptor<StreamQueryRequest, QueryResult> getMethodDescriptor() {
      return ArcadeDbServiceGrpc.getStreamQueryMethod();
    }

    @Override
    public Attributes getAttributes() {
      return Attributes.EMPTY;
    }
  }

  private static final class RecordingCall extends ServerCall<ExecuteQueryRequest, ExecuteQueryResponse> {
    private static final String TRANSPORT_FAILURE = "issue 11210: the transport failed";

    // Whether reading the call's attributes fails, as a transport torn down under the call does
    private final    boolean failingTransport;
    private volatile Status  status;

    private RecordingCall() {
      this(false);
    }

    private RecordingCall(final boolean failingTransport) {
      this.failingTransport = failingTransport;
    }

    @Override
    public void request(final int numMessages) {
    }

    @Override
    public void sendHeaders(final Metadata headers) {
    }

    @Override
    public void sendMessage(final ExecuteQueryResponse message) {
    }

    @Override
    public void close(final Status status, final Metadata trailers) {
      this.status = status;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public MethodDescriptor<ExecuteQueryRequest, ExecuteQueryResponse> getMethodDescriptor() {
      return ArcadeDbServiceGrpc.getExecuteQueryMethod();
    }

    @Override
    public Attributes getAttributes() {
      if (failingTransport)
        throw new IllegalStateException(TRANSPORT_FAILURE);
      return Attributes.EMPTY;
    }
  }
}
