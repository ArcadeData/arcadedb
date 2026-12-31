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

import com.arcadedb.log.LogManager;
import io.grpc.Context;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerStreamTracer;
import io.grpc.Status;
import io.grpc.health.v1.HealthGrpc;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

/**
 * Limits what the calls that name no user in their headers can hold open: those of the administrative service, which carry their
 * credentials in the request, and those of the health and reflection services, which ask for none. A data-plane call is not
 * concerned: its headers are checked before anything of its request is read.
 * <p>
 * Such a call takes a slot when it starts. Five groups of calls have slots of their own, so that one being full never refuses the
 * others: the administrative calls, the probes (every health method, which is what an orchestrator asks), the health watches whose
 * request has not arrived yet, those that are open, and reflection. In each group one client, by its remote address, gets at most a quarter of the slots, or half for reflection.
 * <ul>
 * <li>an administrative call gives its slot back once its request arrived and its credentials were checked: from there on it is
 * the call of a known user, however long it runs;</li>
 * <li>a probe gives it back when it is answered;</li>
 * <li>a health watch takes a slot of the pending ones while its request arrives, then one of the open ones, which it holds as long as
 * it is open: it is meant to stay open;</li>
 * <li>a reflection stream holds it until it ends, and its turn for a large request only until that request is handed on.</li>
 * </ul>
 * A call that ends otherwise, cancelled or with its connection, gives its slot back then. The request must arrive within
 * {@link Limits#requestTimeoutMs()}.
 * <p>
 * What arrives of a request is measured while it arrives, by a {@link ServerStreamTracer}, because the size limit gRPC applies to
 * a message is one for the whole server ({@code arcadedb.grpc.maxMessageSize}), and {@link GrpcRequestSizeLimit} sees a request
 * only once it is complete. A request may always reach {@link #SMALL_REQUEST_BYTES}; only a few at a time may be larger, up to
 * {@link #MAX_RECEIVED_BYTES}. So the memory these requests take together has a known bound.
 * <p>
 * Two parts go together, both added to the same server: {@link #tracerFactory()} and this interceptor, which must run outside the
 * authentication one and outside that of {@link GrpcRequestSizeLimit}, so it is added after them.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class GrpcUnauthenticatedCallLimit implements ServerInterceptor, AutoCloseable {
  /** What a request can always take while it arrives. A request of these services is a few names and credentials. */
  static final int SMALL_REQUEST_BYTES = 64 * 1024;
  /**
   * What a request can take at most while it arrives: twice what {@link GrpcRequestSizeLimit} accepts, which leaves room for
   * {@link #PIECE_BYTES}, so a request that limit accepts is not refused here.
   */
  static final int MAX_RECEIVED_BYTES  = 2 * GrpcRequestSizeLimit.MAX_REQUEST_BYTES;
  /** What each piece of a request is counted for beside its bytes. */
  static final int PIECE_BYTES         = 512;

  private static final long                     LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
  private static final String                   ADMIN_PREFIX       = ArcadeDbAdminServiceGrpc.SERVICE_NAME + "/";
  private static final Context.Key<LimitedCall> CALL_KEY           = Context.key("arcadedb-unauthenticated-call");
  /** The tracer of every call that is not limited: it does nothing, and is shared. */
  private static final ServerStreamTracer       NO_TRACER          = new ServerStreamTracer() {
  };

  /**
   * How many slots a group of calls has.
   *
   * @param calls          the calls that can hold a slot at the same time
   * @param callsPerClient how many of them the same remote address can hold
   * @param largeRequests  how many of them can have a request larger than {@link #SMALL_REQUEST_BYTES}
   */
  record Slots(int calls, int callsPerClient, int largeRequests) {
  }

  /** The limits. They are not settings: a client in normal use stays far below all of them. */
  record Limits(Slots admin, Slots probes, Slots watches, Slots reflection, long requestTimeoutMs) {
    /**
     * The timeout is the time a {@code RemoteGrpcServer} gives a whole call by default, so a client that is still sending its
     * request by then has given up already.
     */
    static final Limits DEFAULT = new Limits(new Slots(2048, 512, 64), new Slots(512, 128, 8), new Slots(4096, 1024, 0),
        new Slots(64, 32, 8), 30_000L);
  }

  private enum Kind {
    ADMIN, PROBE, WATCH, REFLECTION
  }

  private final Group                       admin;
  private final Group                       probes;
  private final Group                       pendingWatches;
  private final Group                       watches;
  private final Group                       reflection;
  private final long                        requestTimeoutMs;
  private final ScheduledThreadPoolExecutor timer;
  // Guarded by this
  private       long                        lastLogNanos = System.nanoTime() - LOG_INTERVAL_NANOS;
  private       long                        notLogged;

  GrpcUnauthenticatedCallLimit(final Limits limits) {
    this.admin = new Group("administrative", limits.admin);
    this.probes = new Group("health", limits.probes);
    // As many as the probes, and none of theirs
    this.pendingWatches = new Group("pending health watch", limits.probes);
    this.watches = new Group("health watch", limits.watches);
    this.reflection = new Group("reflection", limits.reflection);
    this.requestTimeoutMs = limits.requestTimeoutMs;

    // One thread for all the calls, started by the first one that waits for its request and gone after a minute without any. A
    // timeout that is no longer needed leaves the queue at once, so the queue is never longer than the calls holding a slot
    this.timer = new ScheduledThreadPoolExecutor(1, r -> {
      final Thread t = new Thread(r, "arcadedb-grpc-request-timeout");
      t.setDaemon(true);
      return t;
    });
    timer.setRemoveOnCancelPolicy(true);
    timer.setKeepAliveTime(1, TimeUnit.MINUTES);
    timer.allowCoreThreadTimeOut(true);
  }

  /** To call once the servers using this instance are stopped. */
  @Override
  public void close() {
    timer.shutdownNow();
  }

  /** Measures the requests as they arrive. Asked for every call of the server: one that is not limited costs a name comparison. */
  ServerStreamTracer.Factory tracerFactory() {
    return new ServerStreamTracer.Factory() {
      @Override
      public ServerStreamTracer newServerStreamTracer(final String fullMethodName, final Metadata headers) {
        final Kind kind = kindOf(fullMethodName);
        return kind == null ? NO_TRACER : new LimitedCall(kind);
      }
    };
  }

  /** The kind of a call that is limited, or {@code null} for one that is not. */
  private static Kind kindOf(final String fullMethodName) {
    if (fullMethodName.startsWith(ADMIN_PREFIX))
      return GrpcAuthInterceptor.isUnauthenticatedAdminMethod(fullMethodName) ? Kind.PROBE : Kind.ADMIN;
    if (!GrpcAuthInterceptor.isHealthOrReflection(fullMethodName))
      return null;
    if (!fullMethodName.startsWith(HealthGrpc.SERVICE_NAME))
      return Kind.REFLECTION;
    return fullMethodName.equals(HealthGrpc.getWatchMethod().getFullMethodName()) ? Kind.WATCH : Kind.PROBE;
  }

  /** The health watches whose request has not arrived yet. */
  int pendingWatches() {
    return pendingWatches.open();
  }

  /** The calls of {@code fullMethodName} holding a slot now, with those of the methods that share its slots. */
  int openCalls(final String fullMethodName) {
    return switch (kindOf(fullMethodName)) {
      case ADMIN -> admin.open();
      case PROBE -> probes.open();
      case WATCH -> watches.open();
      case REFLECTION -> reflection.open();
      case null -> 0;
    };
  }

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
      final ServerCallHandler<ReqT, RespT> next) {
    // Made by the tracer factory, which gives nothing for a call that is not limited
    final LimitedCall limited = CALL_KEY.get();
    if (limited == null)
      return next.startCall(call, headers);

    if (!limited.start(call))
      return new ServerCall.Listener<>() {
      };

    final ServerCall.Listener<ReqT> listener;
    try {
      listener = next.startCall(new GuardedCall<>(call, limited), headers);
    } catch (final RuntimeException | Error e) {
      // gRPC closes the call, and there is no listener to tell
      limited.release();
      throw e;
    }

    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(listener) {
      @Override
      public void onMessage(final ReqT message) {
        if (!limited.onRequest())
          return;
        try {
          super.onMessage(message);
        } finally {
          // The credentials were checked under the call above, and either the call was closed or it is the call of a known user
          if (limited.kind == Kind.ADMIN)
            limited.release();
        }
      }

      @Override
      public void onHalfClose() {
        if (limited.onHalfClose())
          super.onHalfClose();
      }

      @Override
      public void onCancel() {
        limited.release();
        super.onCancel();
      }

      @Override
      public void onComplete() {
        limited.release();
        super.onComplete();
      }
    };
  }

  /** At most one line a minute: a client that is refused may well try again at once. */
  private void log(final String reason, final SocketAddress client) {
    final long skipped;
    synchronized (this) {
      final long now = System.nanoTime();
      if (now - lastLogNanos < LOG_INTERVAL_NANOS) {
        notLogged++;
        return;
      }
      lastLogNanos = now;
      skipped = notLogged;
      notLogged = 0;
    }
    LogManager.instance().log(this, Level.WARNING, "gRPC call from %s ended: %s (%d more since the last message)", client, reason,
        skipped);
  }

  /**
   * What the slots of one client are counted by: its address, or the network part of an IPv6 one, whose other half a single host is
   * free to choose.
   */
  static Object clientKey(final SocketAddress address) {
    if (!(address instanceof final InetSocketAddress inet) || inet.getAddress() == null)
      return "";
    final InetAddress ip = inet.getAddress();
    return ip instanceof Inet6Address && !ip.isLoopbackAddress() ? (Object) ByteBuffer.wrap(ip.getAddress()).getLong() : ip;
  }

  /** The slots of a group of calls. Locked for a few instructions, when a call starts and ends. */
  private static final class Group {
    private final String             name;
    private final Slots              slots;
    private final Map<Object, int[]> openByClient = new HashMap<>();
    private       int                open;
    private       int                largeRequests;

    private Group(final String name, final Slots slots) {
      this.name = name;
      this.slots = slots;
    }

    private synchronized boolean take(final Object client) {
      if (open >= slots.calls)
        return false;
      final int[] ofClient = openByClient.computeIfAbsent(client, k -> new int[1]);
      if (ofClient[0] >= slots.callsPerClient)
        return false;
      ofClient[0]++;
      open++;
      return true;
    }

    private synchronized void giveBack(final Object client) {
      open--;
      if (--openByClient.get(client)[0] == 0)
        openByClient.remove(client);
    }

    private synchronized boolean takeLargeRequest() {
      if (largeRequests >= slots.largeRequests)
        return false;
      largeRequests++;
      return true;
    }

    private synchronized void giveBackLargeRequest() {
      largeRequests--;
    }

    private synchronized int open() {
      return open;
    }
  }

  /**
   * One limited call: its slot, its timeout, and the measure of its request. The transport thread measures, the call's executor
   * runs the listener, and the timer thread ends a call whose request is late, so the state is guarded by the instance.
   */
  private final class LimitedCall extends ServerStreamTracer {
    private final Kind               kind;
    private       ServerCall<?, ?>   call;
    private       Object             client;
    // The group the call holds a slot of, or null
    private       Group              slotOf;
    private       boolean            largeRequest;
    private       ScheduledFuture<?> timeout;
    // The call was closed, by its handler or by this class: nothing more may be sent on it
    private       boolean            closed;
    // The call was closed by this class: nothing more is handed to its handler
    private       boolean            ended;
    // Read and written by the transport thread only
    private       long               received;

    private LimitedCall(final Kind kind) {
      this.kind = kind;
    }

    // ---- The tracer, on the transport thread

    @Override
    public Context filterContext(final Context context) {
      return context.withValue(CALL_KEY, this);
    }

    /** Some more of a request arrived. */
    @Override
    public void inboundWireSize(final long bytes) {
      received += bytes + PIECE_BYTES;
      if (received > SMALL_REQUEST_BYTES)
        onLargeRequest(received);
    }

    /** A request arrived in full. Only reflection takes more than one: what a call of another kind sends is measured as a whole. */
    @Override
    public void inboundMessageRead(final int seqNo, final long optionalWireSize, final long optionalUncompressedSize) {
      if (kind == Kind.REFLECTION)
        received = 0;
    }

    private synchronized void onLargeRequest(final long size) {
      // No slot any more: the call of a known user, or one that is over
      if (slotOf == null)
        return;
      if (size > MAX_RECEIVED_BYTES)
        end(Status.RESOURCE_EXHAUSTED, "The request exceeds the maximum size of " + GrpcRequestSizeLimit.MAX_REQUEST_BYTES
            + " bytes for this method");
      else if (!largeRequest) {
        largeRequest = slotOf.takeLargeRequest();
        if (!largeRequest)
          end(Status.RESOURCE_EXHAUSTED, "The server is receiving too many large " + slotOf.name + " requests, try again later");
      }
    }

    // ---- The call

    /** Takes a slot for the call and starts the time its request has to arrive, or closes the call when there is no slot. */
    private synchronized boolean start(final ServerCall<?, ?> call) {
      this.call = call;
      this.client = clientKey(call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
      if (!moveTo(switch (kind) {
        case ADMIN -> admin;
        case PROBE -> probes;
        case WATCH -> pendingWatches;
        case REFLECTION -> reflection;
      }))
        return false;
      try {
        timeout = timer.schedule(this::onTimeout, requestTimeoutMs, TimeUnit.MILLISECONDS);
      } catch (final RejectedExecutionException e) {
        // This instance is closed: the call reached a server that is being stopped
        end(Status.UNAVAILABLE, "The server is stopping");
        release();
        return false;
      }
      return true;
    }

    /** Exchanges the slot of the call, if it has one, with one of {@code group}, or ends the call when that has none left. */
    private boolean moveTo(final Group group) {
      if (!group.take(client)) {
        end(Status.RESOURCE_EXHAUSTED, "Too many " + group.name + " calls are open, try again later");
        return false;
      }
      release();
      slotOf = group;
      return true;
    }

    private synchronized void onTimeout() {
      // Null when the request arrived while this was about to run
      if (timeout != null)
        end(Status.DEADLINE_EXCEEDED, "The request did not arrive within " + requestTimeoutMs + " ms");
    }

    /** A request arrived: tells whether to hand it on. */
    private synchronized boolean onRequest() {
      // A health method runs once the client has said its request is complete, so that is what it is waited for
      if (kind == Kind.ADMIN || kind == Kind.REFLECTION)
        cancelTimeout();
      // Before the handler asks for the next request, which takes a turn of its own. A health method keeps its request until the client
      // has said it is complete, so it keeps its turn too
      if (kind == Kind.REFLECTION)
        releaseLargeRequest();
      return !ended;
    }

    /** The client has sent everything: tells whether to hand it on. */
    private synchronized boolean onHalfClose() {
      cancelTimeout();
      if (ended)
        return false;
      return kind != Kind.WATCH || closed || moveTo(watches);
    }

    private void cancelTimeout() {
      if (timeout != null) {
        timeout.cancel(false);
        timeout = null;
      }
    }

    /** Closes the call. Its slot goes back when gRPC says it is over, and what arrived of its request was let go. */
    private void end(final Status status, final String description) {
      if (closed)
        return;
      closed = true;
      ended = true;
      cancelTimeout();
      log(description, call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
      call.close(status.withDescription(description), new Metadata());
    }

    /** Gives back what the call holds. Does nothing the second time. */
    private synchronized void release() {
      cancelTimeout();
      if (slotOf == null)
        return;
      releaseLargeRequest();
      slotOf.giveBack(client);
      slotOf = null;
    }

    /** Gives back the turn for a large request: more of the next one takes another. */
    private void releaseLargeRequest() {
      if (largeRequest) {
        largeRequest = false;
        slotOf.giveBackLargeRequest();
      }
    }
  }

  /**
   * The call its handler answers on. A {@link ServerCall} may not be used by two threads at once, and one that is over refuses
   * whatever is sent on it, so what the handler does excludes {@link LimitedCall#end}, and is dropped after it.
   */
  private static final class GuardedCall<ReqT, RespT> extends ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT> {
    private final LimitedCall limited;

    private GuardedCall(final ServerCall<ReqT, RespT> delegate, final LimitedCall limited) {
      super(delegate);
      this.limited = limited;
    }

    @Override
    public void sendHeaders(final Metadata headers) {
      synchronized (limited) {
        if (!limited.ended)
          super.sendHeaders(headers);
      }
    }

    @Override
    public void sendMessage(final RespT message) {
      synchronized (limited) {
        if (!limited.ended)
          super.sendMessage(message);
      }
    }

    @Override
    public void close(final Status status, final Metadata trailers) {
      synchronized (limited) {
        if (limited.ended)
          return;
        limited.closed = true;
        // A probe is a few bytes to answer: what is left of it does not wait for the client to read them
        if (limited.kind == Kind.PROBE)
          limited.release();
        super.close(status, trailers);
      }
    }
  }
}
