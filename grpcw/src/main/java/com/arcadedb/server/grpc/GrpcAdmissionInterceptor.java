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
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.server.ArcadeDBServer;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Makes the RPCs of {@code ArcadeDbService} wait for the query admission gate (issue #9518) like the requests of every
 * other protocol: in arrival order, when a slot is free and the running queries leave enough of the heap budget.
 * <p>
 * A unary or server-streaming RPC runs its handler in {@code onHalfClose}, on a thread of the gRPC executor, so that is
 * where it is admitted. The slot goes back BEFORE the call is closed towards the client, which is what a blocking client
 * waits for, and at the latest when the handler returns: a client that has just read the answer never finds its own slot
 * still held, so one slot and no queue serve a sequential client without refusing it (issue #10053). A refused RPC is
 * closed with the status the service gives every retryable failure ({@code ABORTED}, through {@link GrpcErrorMapper})
 * before its handler ever ran, so it leaves nothing behind.
 * <p>
 * A server-streaming RPC ({@code StreamQuery}, {@code TimeSeriesQuery}) produces its answer batch by batch, at the pace its
 * client reads it. It holds the slot only while it works: its handler gives the slot back when the transport is not ready for the
 * next message, and takes one again, in the queue like any other request, before it produces the next batch
 * ({@link CallAdmission}). A call refused that slot ends with {@code ABORTED}.
 * <p>
 * The same RPCs are registered in the server's running statements once admitted (issue #9689), so {@code list queries}
 * and {@code SHOW TRANSACTIONS} list them and a terminate stops them. Unlike the slot, the entry goes only once the handler
 * has returned, after whatever it still cleans up behind its answer. A client that gives up on the call - it cancels it,
 * its deadline expires, its connection drops - terminates the entry: nobody is left to read the answer of the work.
 * <p>
 * Not gated: the admin service, health and reflection, which must stay answerable on a server busy with queries;
 * {@code BeginTransaction} and {@code RollbackTransaction}, which only manage a transaction and must never wait behind the
 * queries a rollback would release; and the client-streaming loads ({@code InsertStream}, {@code InsertBidirectional},
 * {@code GraphBatchLoad}, {@code TimeSeriesWriteStream}), whose handler holds per-stream state from the first chunk on:
 * a refusal between two chunks would have to go through each stream's own error path rather than close the call
 * under it. Not gated is not unlisted: those four open their registry entry themselves, for the whole stream, once the
 * first chunk names the database ({@link StreamingLoadEntry}, issue #9875).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GrpcAdmissionInterceptor implements ServerInterceptor {
  /** The peer of a client-streaming load, for the entry its handler opens ({@link StreamingLoadEntry}, issue #9962). */
  static final Context.Key<RunningQuery.Client> CLIENT_KEY = Context.key("arcadedb-client");
  /**
   * Who terminated a statement whose client gave up on the call. An instance of its own on purpose, which is what
   * {@link StringBuilder#toString()} answers, never the interned literal: {@link #stoppedByItsClient} recognises it by
   * reference, so no name an administrator's terminate records - a user may be called anything, this text included - is taken
   * for a client that gave up (issue #14732).
   */
  private static final String CLIENT_GAVE_UP = new StringBuilder("client (call cancelled)").toString();
  /** The admission of the server-streaming RPC being served, for its handler to give the slot back while it waits for its client. */
  private static final Context.Key<CallAdmission> ADMISSION_KEY = Context.key("arcadedb-admission");
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);
  private static final Set<String>          NOT_GATED       = Set.of(//
      ArcadeDbServiceGrpc.getBeginTransactionMethod().getFullMethodName(),//
      ArcadeDbServiceGrpc.getRollbackTransactionMethod().getFullMethodName());

  private final ArcadeDBServer server;

  GrpcAdmissionInterceptor(final ArcadeDBServer server) {
    this.server = server;
  }

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
      final ServerCallHandler<ReqT, RespT> next) {
    final MethodDescriptor<ReqT, RespT> method = call.getMethodDescriptor();
    if (!isGated(method)) {
      // A client-streaming load opens its entry itself, from the handler, where the call is out of reach: it reads its
      // client from the Context (issue #9962)
      if (isStreamingLoad(method))
        return Contexts.interceptCall(Context.current().withValue(CLIENT_KEY, client(call)), call, headers, next);
      return next.startCall(call, headers);
    }

    // The handler closes THIS call, so the slot can go back at the moment the answer leaves the server (issue #10053)
    final AdmittedCall<ReqT, RespT> admittedCall = new AdmittedCall<>(call);
    // A stream is read over time: its handler gives the slot back while it waits for its client and takes one again to go on. It
    // finds the admission in the Context the interceptors after this one derive theirs from, and which they attach for each
    // callback: set here, once, when the call starts, not around one callback of this listener
    final ServerCall.Listener<ReqT> handler = method.getType() == MethodDescriptor.MethodType.SERVER_STREAMING ?
        Contexts.interceptCall(Context.current().withValue(ADMISSION_KEY, admittedCall.admission), admittedCall, headers, next) :
        next.startCall(admittedCall, headers);

    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(handler) {
      // The request, which says what the statement is: a gated RPC sends exactly one
      private Object request;

      @Override
      public void onMessage(final ReqT message) {
        request = message;
        super.onMessage(message);
      }

      @Override
      public void onHalfClose() {
        final QueryAdmissionGate.Ticket admission;
        try {
          admission = QueryAdmissionGate.getInstance().admit();
        } catch (final QueryAdmissionException e) {
          final StatusRuntimeException refusal = GrpcErrorMapper.toStatusRuntimeException(e, null, null, concealErrors());
          call.close(refusal.getStatus(), refusal.getTrailers() != null ? refusal.getTrailers() : new Metadata());
          return;
        }
        admittedCall.admission.admitted(admission);
        // Everything after the admission runs inside the try (issue #11061): a failure to list the call or to watch its Context
        // escapes onHalfClose before the handler ever closes the AdmittedCall, and gRPC then closes the raw call, so the finally
        // below is the only release point left for the slot
        final Context context = Context.current();
        RunningQuery runningQuery = null;
        Context.CancellationListener onCancel = null;
        try {
          runningQuery = register(method, headers, request, client(call));
          if (runningQuery != null) {
            // A cancelled call cancels its Context at once, on a thread of its own, while the handler still runs here
            final RunningQuery listed = runningQuery;
            onCancel = cancelled -> listed.terminate(CLIENT_GAVE_UP);
            context.addListener(onCancel, Runnable::run);
          }
          super.onHalfClose();
        } finally {
          if (onCancel != null)
            context.removeListener(onCancel);
          try {
            // A NO-OP WHEN THE CALL WAS CLOSED BEFORE: THE TICKET GIVES THE SLOT BACK ONCE
            admittedCall.admission.end();
          } finally {
            // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER
            if (runningQuery != null)
              runningQuery.close();
          }
        }
      }
    };
  }

  /**
   * Tells whether {@code runningQuery} was stopped by this interceptor because the client of its call gave up - it cancelled
   * the call, its deadline expired, its connection dropped - and not by anybody else: the first terminate wins and is the one
   * the entry records, so a statement an administrator terminated before its client went away answers {@code false}. A read
   * stopped this way keeps its transaction (issue #14732).
   */
  @SuppressWarnings("StringEquality")
  static boolean stoppedByItsClient(final RunningQuery runningQuery) {
    // BY REFERENCE: THE TEXT ALONE COULD BE THE NAME OF THE USER WHO TERMINATED THE STATEMENT
    return runningQuery.getTerminatedBy() == CLIENT_GAVE_UP;
  }

  /**
   * The call the handler answers on. Its {@code close} - the status a blocking client or a stream iterator waits for - gives
   * the admission ticket back first, so a client that has read the end of a call can start the next one at once (issue
   * #10053). The ticket is closed again, to no effect, when the handler returns; the call may be closed from any thread, and
   * a ticket is safe to close from one that did not take it.
   */
  private static final class AdmittedCall<ReqT, RespT> extends ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT> {
    // GIVEN THE TICKET BY THE LISTENER ON THE THREAD THAT ADMITS THE CALL, BEFORE THE HANDLER THAT CLOSES IT RUNS
    private final CallAdmission admission = new CallAdmission(false);

    private AdmittedCall(final ServerCall<ReqT, RespT> delegate) {
      super(delegate);
    }

    @Override
    public void close(final Status status, final Metadata trailers) {
      admission.end();
      super.close(status, trailers);
    }
  }

  /**
   * The slot of an admitted call, which a server-streaming handler gives back while its client does not read and takes again
   * before it produces more, the way a Bolt PULL does for each batch of rows: the slot covers the work of producing a batch, not
   * the time the client takes to read it.
   * <p>
   * Once {@link #end()} ran, the call is over: nothing is admitted again, whatever thread still asks. {@link #admitAgain()}
   * answers {@code false} when no slot can be had, and keeps the refusal ({@link #refusal()}) for the stream to end with, as
   * it ends with any other refused request ({@code ABORTED}). Safe to call from any thread: a statement of a client-managed
   * transaction streams from the transaction's own thread, not from the thread that admitted the call.
   */
  static final class CallAdmission {
    /** What a handler that runs outside an admitted call finds: it holds no slot, and none is taken for it. */
    static final CallAdmission NONE = new CallAdmission(true);

    private static final BooleanSupplier NOBODY = () -> false;

    // THE SLOT THE CALL HOLDS NOW, NULL WHILE IT WAITS FOR ITS CLIENT
    private final AtomicReference<QueryAdmissionGate.Ticket> held = new AtomicReference<>();
    private volatile boolean                                  ended;
    // WHETHER OTHER WORK OF THE STREAM'S TRANSACTION WAITS BEHIND IT ON THE TRANSACTION'S THREAD
    private volatile BooleanSupplier                          waitedFor = NOBODY;
    private volatile QueryAdmissionException                  refusal;

    private CallAdmission(final boolean ended) {
      this.ended = ended;
    }

    /** The slot the call was admitted with. */
    private void admitted(final QueryAdmissionGate.Ticket ticket) {
      held.set(ticket);
    }

    /** Gives the slot back, before a wait for the client. Does nothing when the call holds none. */
    void giveBack() {
      final QueryAdmissionGate.Ticket ticket = held.getAndSet(null);
      if (ticket != null)
        ticket.close();
    }

    /**
     * Takes a slot again, once the client reads on and more of the answer has to be produced. Does nothing when the call holds
     * one, or is over. A call whose stream has other work of its transaction queued behind it takes a slot only if one is free
     * now: that work belongs to calls that hold a slot of their own while they wait for this stream to end, so the queue could
     * hold this one back until one of them gave up.
     *
     * @param abandoned says that the client of the call has cancelled it: the wait for a slot ends then, and the call is not
     *                  refused, there being nobody to answer
     * @return false when no slot could be had: the call waited too long for one, found the queue full, was interrupted, or
     * had to take one at once and none was free ({@link #refusal()} says why), or its client cancelled it while it waited
     */
    boolean admitAgain(final BooleanSupplier abandoned) {
      if (ended || held.get() != null)
        return true;
      final QueryAdmissionGate.Ticket ticket;
      try {
        final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();
        ticket = gate.admit(waitedFor.getAsBoolean() ? 0 : GlobalConfiguration.QUERY_QUEUE_TIMEOUT.getValueAsLong(), abandoned);
      } catch (final QueryAdmissionException e) {
        if (!abandoned.getAsBoolean())
          refusal = e;
        return false;
      }
      if (!held.compareAndSet(null, ticket)) {
        ticket.close();
        return true;
      }
      // THE CALL ENDED WHILE THIS ONE WAITED FOR ITS SLOT: NOBODY CLOSES IT BUT THIS THREAD
      if (ended)
        giveBack();
      return true;
    }

    /** Why {@link #admitAgain()} found no slot, or {@code null}. */
    QueryAdmissionException refusal() {
      return refusal;
    }

    /**
     * Tells whether other work of the stream's transaction waits behind the stream on the transaction's thread. Ignored by a
     * call that is over, which includes {@link #NONE}: that one is shared.
     */
    void waitedForBy(final BooleanSupplier waitedFor) {
      if (!ended)
        this.waitedFor = waitedFor;
    }

    /** Gives the slot back for good: the call is closed, or the handler returned. */
    void end() {
      ended = true;
      giveBack();
    }
  }

  /**
   * Opens the registry entry of an admitted RPC on the calling thread, described by its request when it carries a
   * statement (issue #9689). A transaction's statements run on the transaction's own thread, where the service binds it.
   * {@code null} when the interceptor runs without a server, which keeps no registry ({@link StreamingLoadEntry} reads it
   * the same way): the call is admitted and served, only not listed.
   */
  private RunningQuery register(final MethodDescriptor<?, ?> method, final Metadata headers, final Object request,
      final RunningQuery.Client client) {
    if (server == null)
      return null;

    // Who the call was authenticated as, by its headers or its session: never a name the payload carries
    final String user = GrpcAuthInterceptor.USER_CONTEXT_KEY.get();
    String database = requestDatabase(request);
    if (database == null || database.isEmpty())
      database = headers.get(DATABASE_HEADER);
    String language = null;
    String text = method.getBareMethodName();
    if (request instanceof ExecuteQueryRequest query) {
      language = query.getLanguage();
      text = query.getQuery();
    } else if (request instanceof ExecuteCommandRequest command) {
      language = command.getLanguage();
      text = command.getCommand();
    } else if (request instanceof StreamQueryRequest stream) {
      language = stream.getLanguage();
      text = stream.getQuery();
    }
    if (language != null && language.isEmpty())
      language = "sql";

    final RunningQuery runningQuery = server.getRunningQueries()
        .register(database != null && !database.isEmpty() ? database : null, user, "grpc", null, null, client);
    runningQuery.setStatement(language, text);
    return runningQuery;
  }

  /**
   * The database a request names in its own {@code database} field - every data RPC of the service carries one - or
   * {@code null}. Read through the message descriptor, so an RPC added later is covered without being listed here.
   */
  private static String requestDatabase(final Object request) {
    if (!(request instanceof Message message))
      return null;
    final Descriptors.FieldDescriptor field = message.getDescriptorForType().findFieldByName("database");
    return field != null && field.getJavaType() == Descriptors.FieldDescriptor.JavaType.STRING ?
        (String) message.getField(field) :
        null;
  }

  /** Like the service: in production the refusal is answered without the exception's own text (issue #7472). */
  private boolean concealErrors() {
    return server != null && server.isProductionMode();
  }

  /**
   * The admission of the server-streaming RPC the calling thread serves, to read on the thread the call was dispatched on:
   * {@link CallAdmission#NONE} when the call is not admitted through this interceptor.
   */
  static CallAdmission currentAdmission() {
    final CallAdmission admission = ADMISSION_KEY.get();
    return admission != null ? admission : CallAdmission.NONE;
  }

  static boolean isGated(final MethodDescriptor<?, ?> method) {
    return ArcadeDbServiceGrpc.SERVICE_NAME.equals(method.getServiceName())//
        && method.getType().clientSendsOneMessage()//
        && !NOT_GATED.contains(method.getFullMethodName());
  }

  /** The client-streaming loads of the service, which are not gated but open their own entry ({@link StreamingLoadEntry}). */
  static boolean isStreamingLoad(final MethodDescriptor<?, ?> method) {
    return ArcadeDbServiceGrpc.SERVICE_NAME.equals(method.getServiceName()) && !method.getType().clientSendsOneMessage();
  }

  /**
   * The client of {@code call}, as {@code list queries} names it beside the user (issue #9962): its peer, when the
   * transport reports one.
   */
  static RunningQuery.Client client(final ServerCall<?, ?> call) {
    return RunningQuery.Client.of(null, call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
  }
}
