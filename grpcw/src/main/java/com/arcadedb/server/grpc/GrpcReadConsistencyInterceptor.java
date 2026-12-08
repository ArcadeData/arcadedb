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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.server.HAReadConsistency;
import com.arcadedb.server.HAReplicatedDatabase;
import com.arcadedb.server.http.RetryLaterException;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;

/**
 * Read-your-writes on a Raft cluster for gRPC clients, the contract HTTP has had since issue #5845 (issue #11948).
 * <ul>
 *   <li>Every response of a call that reached a replicated database carries {@code x-arcadedb-commit-index}: the last
 *   Raft index the answering server had applied when it answered, or the index a write of the call is committed at when
 *   that is higher (a commit whose local apply is behind, issue #11742). After a commit that is a bookmark covering it.</li>
 *   <li>A call that sends that value back as {@code x-arcadedb-read-after} makes a follower apply at least that much
 *   before it reads, and {@code x-arcadedb-read-consistency} ({@code eventual}, {@code read_your_writes},
 *   {@code linearizable}) picks the level. Without the header the server's {@code arcadedb.ha.readConsistency}
 *   applies, as it does to HTTP reads.</li>
 * </ul>
 * The consistency is a thread-local of the replicated database, so it is set where the statement runs: by
 * {@link ArcadeDbGrpcService} when it resolves the database on the call's thread, and on the dedicated thread of a
 * client transaction for the statements it runs there. This interceptor parses the headers, clears what the call's
 * thread was given after each callback, and writes the bookmark into the response.
 */
class GrpcReadConsistencyInterceptor implements ServerInterceptor {

  static final Metadata.Key<String> READ_CONSISTENCY_HEADER =
      Metadata.Key.of("x-arcadedb-read-consistency", Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> READ_AFTER_HEADER       =
      Metadata.Key.of("x-arcadedb-read-after", Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> COMMIT_INDEX_HEADER     =
      Metadata.Key.of("x-arcadedb-commit-index", Metadata.ASCII_STRING_MARSHALLER);

  private static final Context.Key<ReadConsistency> CALL = Context.key("arcadedb-read-consistency");

  /**
   * What one call asked for, and the replicated database it reached, whose applied index its response carries, raised to the
   * index the writes of the call are committed at.
   */
  static final class ReadConsistency {
    // One state is allocated per call: the write index is a field raised through this updater, not an AtomicLong of its own
    private static final AtomicLongFieldUpdater<ReadConsistency> WRITTEN_AT =
        AtomicLongFieldUpdater.newUpdater(ReadConsistency.class, "writtenAt");

    private final    Database.READ_CONSISTENCY requested;
    private final    long                      readAfter;
    private volatile HAReplicatedDatabase      database;
    // The highest index a write this call made is known to be committed at, kept here because the thread that committed
    // (a transaction's own thread, a stream's executor) is not the one that writes the response
    private volatile long                      writtenAt = -1;

    ReadConsistency(final Database.READ_CONSISTENCY requested, final long readAfter) {
      this.requested = requested;
      this.readAfter = readAfter;
    }

    /**
     * Applies the call's consistency to the statements the current thread runs next on {@code database}; a no-op on a
     * database that is not replicated. Undone by {@link #clear()}.
     *
     * @param serverConfiguration the configuration of the SERVER, where the level of a call that names none is set: the
     *                            configuration of a database never holds it ({@link HAReadConsistency#serverDefault}), so read
     *                            from there an operator's {@code arcadedb.ha.readConsistency} never reached a gRPC read (issue
     *                            #14725)
     */
    void applyTo(final Database database, final ContextConfiguration serverConfiguration) {
      final HAReplicatedDatabase haDb = replicated(database);
      if (haDb != null)
        applyTo(haDb, requested != null ? null : serverConfiguration.getValueAsString(GlobalConfiguration.HA_READ_CONSISTENCY));
    }

    /**
     * Binds {@code haDb} and sets the call's consistency on the current thread: the requested level, or else
     * {@code configured} ({@code arcadedb.ha.readConsistency} of the server), the level a read without headers gets. A
     * configured value that names no level sets none, as over HTTP.
     */
    void applyTo(final HAReplicatedDatabase haDb, final String configured) {
      bind(haDb);
      final Database.READ_CONSISTENCY consistency = requested != null ? requested : HAReadConsistency.levelOf(configured);
      if (consistency != null)
        haDb.setReadConsistencyContext(consistency, readAfter);
    }

    /**
     * Whether the call needs the Raft log to be answered correctly: the rule HTTP decides on
     * ({@link HAReadConsistency#needsTheRaftLog}), on the level the call named or else the default of the server, and on the
     * bookmark it sent.
     */
    boolean needsTheRaftLog(final ContextConfiguration serverConfiguration) {
      return HAReadConsistency.needsTheRaftLog(HAReadConsistency.effectiveLevel(requested, serverConfiguration), readAfter >= 0);
    }

    /** Records the replicated database the call reached, for the bookmark of its response, without touching the thread. */
    void bind(final Database database) {
      final HAReplicatedDatabase haDb = replicated(database);
      if (haDb != null)
        bind(haDb);
    }

    void bind(final HAReplicatedDatabase haDb) {
      this.database = haDb;
    }

    /**
     * Clears the current thread's consistency, after keeping what its writes are committed at for the response. The context is
     * ONE thread-local shared by every replicated database ({@code RaftReplicatedDatabase}), so clearing through the database
     * bound last also clears what an earlier database of the same call set on this thread.
     */
    void clear() {
      final HAReplicatedDatabase haDb = database;
      if (haDb != null) {
        WRITTEN_AT.accumulateAndGet(this, haDb.getCommitIndexBookmark(), Math::max);
        haDb.clearReadConsistencyContext();
      }
    }

    /**
     * The bookmark of the response: the applied index of the database, or the index a write of the call is committed at when
     * that is higher, as HTTP answers (issue #11742): a commit acknowledged at an index this node's apply has not reached
     * (the wait for it ran out, or the apply failed) is still covered. The write is read from the thread that made it, which
     * is this one for a call whose statements run on its own thread, and recorded by {@link #clear()} for the others.
     */
    long appliedIndex() {
      final HAReplicatedDatabase haDb = database;
      return haDb != null ? Math.max(haDb.getCommitIndexBookmark(), writtenAt) : -1;
    }
  }

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
      final ServerCallHandler<ReqT, RespT> next) {
    final ReadConsistency state;
    try {
      state = new ReadConsistency(parseConsistency(headers.get(READ_CONSISTENCY_HEADER)),
          parseReadAfter(headers.get(READ_AFTER_HEADER)));
    } catch (final IllegalArgumentException e) {
      // The value is not echoed back, as over HTTP: it is client input
      call.close(Status.INVALID_ARGUMENT.withDescription(e.getMessage()), new Metadata());
      return new ServerCall.Listener<>() {
      };
    }

    final ServerCall<ReqT, RespT> withBookmark = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
      private boolean headersSent;

      @Override
      public void sendHeaders(final Metadata responseHeaders) {
        putBookmark(responseHeaders, state);
        headersSent = true;
        super.sendHeaders(responseHeaders);
      }

      @Override
      public void close(final Status status, final Metadata trailers) {
        // A call answered without headers (an error, or an empty stream) carries the bookmark in its trailers: on a
        // failure the commits made before it still have to be readable, the same rule as HTTP (issue #5862)
        if (!headersSent)
          putBookmark(trailers, state);
        super.close(status, trailers);
      }
    };

    final ServerCall.Listener<ReqT> delegate = Contexts.interceptCall(Context.current().withValue(CALL, state), withBookmark,
        headers, next);
    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
      @Override
      public void onMessage(final ReqT message) {
        runAndClear(() -> super.onMessage(message), state);
      }

      @Override
      public void onHalfClose() {
        runAndClear(super::onHalfClose, state);
      }

      @Override
      public void onCancel() {
        runAndClear(super::onCancel, state);
      }

      @Override
      public void onComplete() {
        runAndClear(super::onComplete, state);
      }

      @Override
      public void onReady() {
        runAndClear(super::onReady, state);
      }
    };
  }

  /**
   * Runs one listener callback and clears what it gave the call's thread: whatever resolved a database there set the
   * consistency on that thread, which gRPC hands to the next call once the callback returns.
   */
  private static void runAndClear(final Runnable callback, final ReadConsistency state) {
    try {
      callback.run();
    } finally {
      state.clear();
    }
  }

  /**
   * Wraps work a call hands to a thread of its own (the executor of a bidirectional stream), which resolves the database
   * there and so sets the consistency on that thread, where no listener callback clears it. Run it inside the call's
   * {@link Context} ({@code Context.wrap}), so {@link #current()} finds the call's state.
   */
  static Runnable clearingAfter(final Runnable task) {
    return () -> {
      try {
        task.run();
      } finally {
        final ReadConsistency state = current();
        if (state != null)
          state.clear();
      }
    };
  }

  /** The call's state when the current thread runs inside one, for the work it hands to another thread. */
  static ReadConsistency current() {
    return CALL.get();
  }

  /**
   * Refuses a call that needs the Raft log to be answered correctly when the database it reached is a plain instance of a
   * server whose HA plugin has not wrapped the databases yet ({@code ArcadeDBServer.isAwaitingHAWrapper()}): it holds what the
   * crash recovery left on disk, before the Raft log was replayed over it, so the call would be answered without the writes
   * the cluster acknowledged. {@link ReadConsistency#applyTo} is a no-op on such a database, which is how the call used to be
   * served from it as if it had asked for EVENTUAL (issue #14725). HTTP refuses the same reads with a 503 (issue #14419).
   *
   * @param state               what the call asked for, null for a call that runs outside this interceptor: it named no level
   *                            and no bookmark, so the default of the server decides
   * @param haWrapperPending    {@code isAwaitingHAWrapper()} as it was read BEFORE {@code database} was resolved, or looked at
   *                            for one resolved long ago (a transaction's): a database resolved, or looked at, while it is
   *                            false is the wrapped one, and one resolved while it is true may be plain
   * @param serverConfiguration the configuration of the server, for the level of a call that names none
   * @throws StatusRuntimeException see {@link #startingRefusal()}
   */
  static void refuseWhatNeedsTheRaftLog(final ReadConsistency state, final Database database, final boolean haWrapperPending,
      final ContextConfiguration serverConfiguration) {
    if (!haWrapperPending || replicated(database) != null)
      return;
    if (state != null ? state.needsTheRaftLog(serverConfiguration) :
        HAReadConsistency.needsTheRaftLog(HAReadConsistency.serverDefault(serverConfiguration), false))
      throw startingRefusal();
  }

  /**
   * The answer to a read refused by {@link #refuseWhatNeedsTheRaftLog}: {@code UNAVAILABLE}, gRPC's word for HTTP's 503, named
   * as a {@link NeedRetryException} in the class-name trailer. The status is chosen here because the type alone would be
   * answered {@code ABORTED}, the status of a transaction conflict, and the trailer is what tells this refusal, of which
   * nothing ran, from a lost connection: the client rebuilds a {@link NeedRetryException} from it and runs the call again.
   * <p>
   * Its cause is the exception HTTP raises for the same refusal. It never leaves the server, and it is what classifies the
   * failure for the log: a status with no cause reads as a server fault, written at SEVERE with its stack trace for every
   * call a starting node turns away.
   */
  static StatusRuntimeException startingRefusal() {
    final Metadata trailers = new Metadata();
    trailers.put(GrpcErrorMapper.EXCEPTION_CLASS_KEY, NeedRetryException.class.getName());
    return Status.UNAVAILABLE.withDescription(HAReadConsistency.STARTING_REFUSAL)
        .withCause(new RetryLaterException(HAReadConsistency.STARTING_REFUSAL, HAReadConsistency.STARTING_RETRY_AFTER_SECONDS))
        .asRuntimeException(trailers);
  }

  static Database.READ_CONSISTENCY parseConsistency(final String raw) {
    if (raw == null || raw.isBlank())
      return null;
    try {
      return Database.READ_CONSISTENCY.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid read consistency: expected eventual, read_your_writes or linearizable");
    }
  }

  static long parseReadAfter(final String raw) {
    if (raw == null || raw.isBlank())
      return -1;
    try {
      return Long.parseLong(raw.trim());
    } catch (final NumberFormatException e) {
      throw new IllegalArgumentException("Invalid read-consistency bookmark");
    }
  }

  private static void putBookmark(final Metadata metadata, final ReadConsistency state) {
    final long applied = state.appliedIndex();
    if (applied >= 0)
      metadata.put(COMMIT_INDEX_HEADER, String.valueOf(applied));
  }

  /**
   * The replicated database the statements run on {@code database} go through, null when there is none.
   * <p>
   * A handle of the server keeps the instance it was built around and runs its statements through the one the embedded
   * database is served through NOW ({@code ServerDatabase.current()}). The two differ for a handle resolved before the HA
   * plugin wrapped the database, which a transaction begun then holds to its end: it was built around the plain instance
   * and, once the plugin has wrapped it, runs through the replicated one. So the embedded database is asked too: answering
   * from the captured instance alone, the statements of such a transaction never had their consistency applied, however
   * long it outlived the start of the node (issue #14725).
   */
  private static HAReplicatedDatabase replicated(final Database database) {
    if (database instanceof HAReplicatedDatabase haDb)
      return haDb;
    if (database instanceof DatabaseInternal internal) {
      if (internal.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb)
        return haDb;
      final DatabaseInternal embedded = internal.getEmbedded();
      if (embedded != null && embedded != internal && embedded.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb)
        return haDb;
    }
    return null;
  }
}
