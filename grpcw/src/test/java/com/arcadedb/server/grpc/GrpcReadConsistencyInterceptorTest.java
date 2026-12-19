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
import com.arcadedb.server.HAServerPlugin;
import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The parsing, the bookmark and the clearing of {@link GrpcReadConsistencyInterceptor} without a cluster (issue #11948):
 * {@code GrpcFollowerForwardingIT.ReadYourWrites} proves the follower read end to end, this pins the rules it relies on.
 */
class GrpcReadConsistencyInterceptorTest {

  @Test
  void aMissingOrBlankConsistencyLeavesTheConfiguredOne() {
    assertThat(GrpcReadConsistencyInterceptor.parseConsistency(null)).isNull();
    assertThat(GrpcReadConsistencyInterceptor.parseConsistency("")).isNull();
    assertThat(GrpcReadConsistencyInterceptor.parseConsistency("   ")).isNull();
  }

  @Test
  void theConsistencyIsReadInAnyCaseAndTrimmed() {
    assertThat(GrpcReadConsistencyInterceptor.parseConsistency("eventual")).isEqualTo(Database.READ_CONSISTENCY.EVENTUAL);
    assertThat(GrpcReadConsistencyInterceptor.parseConsistency(" Read_Your_Writes ")).isEqualTo(
        Database.READ_CONSISTENCY.READ_YOUR_WRITES);
    assertThat(GrpcReadConsistencyInterceptor.parseConsistency("LINEARIZABLE")).isEqualTo(Database.READ_CONSISTENCY.LINEARIZABLE);
  }

  @Test
  void anUnknownConsistencyIsRefusedWithoutEchoingIt() {
    assertThatThrownBy(() -> GrpcReadConsistencyInterceptor.parseConsistency("strong<script>"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageNotContaining("strong");
  }

  @Test
  void aMissingOrBlankBookmarkIsNoBookmark() {
    assertThat(GrpcReadConsistencyInterceptor.parseReadAfter(null)).isEqualTo(-1L);
    assertThat(GrpcReadConsistencyInterceptor.parseReadAfter("")).isEqualTo(-1L);
    assertThat(GrpcReadConsistencyInterceptor.parseReadAfter("  ")).isEqualTo(-1L);
  }

  @Test
  void aBookmarkIsTrimmedAndANegativeOneMeansNone() {
    assertThat(GrpcReadConsistencyInterceptor.parseReadAfter(" 42 ")).isEqualTo(42L);
    assertThat(GrpcReadConsistencyInterceptor.parseReadAfter("-1")).isEqualTo(-1L);
  }

  @Test
  void aBookmarkThatIsNotANumberIsRefusedWithoutEchoingIt() {
    assertThatThrownBy(() -> GrpcReadConsistencyInterceptor.parseReadAfter("12abc"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageNotContaining("12abc");
  }

  @Test
  void aMalformedHeaderClosesTheCallWithInvalidArgumentBeforeTheHandler() {
    final Metadata headers = new Metadata();
    headers.put(GrpcReadConsistencyInterceptor.READ_AFTER_HEADER, "secret-value");
    final RecordingCall call = new RecordingCall();
    final boolean[] started = { false };

    new GrpcReadConsistencyInterceptor().interceptCall(call, headers, (c, h) -> {
      started[0] = true;
      return new ServerCall.Listener<>() {
      };
    });

    assertThat(started[0]).isFalse();
    assertThat(call.closedWith.getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(call.closedWith.getDescription()).doesNotContain("secret-value");
  }

  @Test
  void theBookmarkGoesInTheResponseHeaders() {
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(17);
    final RecordingCall call = new RecordingCall();

    final ServerCall.Listener<String> listener = start(call, new Metadata(), c -> {
      GrpcReadConsistencyInterceptor.current().applyTo(db, null);
      c.sendHeaders(new Metadata());
      c.close(Status.OK, new Metadata());
    });
    listener.onHalfClose();

    assertThat(call.sentHeaders.get(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isEqualTo("17");
    assertThat(call.closedTrailers.get(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isNull();
  }

  @Test
  void aCallClosedWithoutHeadersCarriesTheBookmarkInItsTrailers() {
    // A failure still has to tell the client what it can read back of the commits made before it (issue #5862)
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(23);
    final RecordingCall call = new RecordingCall();

    final ServerCall.Listener<String> listener = start(call, new Metadata(), c -> {
      GrpcReadConsistencyInterceptor.current().bind(db);
      c.close(Status.ABORTED, new Metadata());
    });
    listener.onHalfClose();

    assertThat(call.sentHeaders).isNull();
    assertThat(call.closedWith.getCode()).isEqualTo(Status.Code.ABORTED);
    assertThat(call.closedTrailers.get(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isEqualTo("23");
  }

  @Test
  void aCallThatReachedNoReplicatedDatabaseCarriesNoBookmark() {
    final RecordingCall call = new RecordingCall();

    final ServerCall.Listener<String> listener = start(call, new Metadata(), c -> {
      c.sendHeaders(new Metadata());
      c.close(Status.OK, new Metadata());
    });
    listener.onHalfClose();

    assertThat(call.sentHeaders.containsKey(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isFalse();
    assertThat(call.closedTrailers.containsKey(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isFalse();
  }

  @Test
  void theRequestedConsistencyAndBookmarkAreSetAndClearedAfterEveryCallback() {
    final Metadata headers = new Metadata();
    headers.put(GrpcReadConsistencyInterceptor.READ_CONSISTENCY_HEADER, "read_your_writes");
    headers.put(GrpcReadConsistencyInterceptor.READ_AFTER_HEADER, "99");
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(100);
    final RecordingCall call = new RecordingCall();

    final ServerCall.Listener<String> listener = start(call, headers, c -> GrpcReadConsistencyInterceptor.current().applyTo(db, "eventual"));

    listener.onMessage("m");
    assertThat(db.set).containsExactly(Database.READ_CONSISTENCY.READ_YOUR_WRITES + "@99");
    assertThat(db.cleared).as("onMessage clears what it set").isEqualTo(1);
    listener.onHalfClose();
    assertThat(db.cleared).as("onHalfClose clears what it set").isEqualTo(2);
    listener.onReady();
    assertThat(db.cleared).as("onReady clears").isEqualTo(3);
    listener.onCancel();
    assertThat(db.cleared).as("onCancel clears").isEqualTo(4);
    listener.onComplete();
    assertThat(db.cleared).as("onComplete clears").isEqualTo(5);
  }

  @Test
  void aCallbackThatThrowsStillClears() {
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(1);
    final ServerCall.Listener<String> listener = start(new RecordingCall(), new Metadata(), c -> {
      GrpcReadConsistencyInterceptor.current().applyTo(db, "linearizable");
      throw new IllegalStateException("boom");
    });

    assertThatThrownBy(listener::onHalfClose).isInstanceOf(IllegalStateException.class);
    assertThat(db.set).containsExactly(Database.READ_CONSISTENCY.LINEARIZABLE + "@-1");
    assertThat(db.cleared).isEqualTo(1);
  }

  @Test
  void withoutAHeaderTheConfiguredConsistencyApplies() {
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(1);
    final ServerCall.Listener<String> listener = start(new RecordingCall(), new Metadata(),
        c -> GrpcReadConsistencyInterceptor.current().applyTo(db, "linearizable"));
    listener.onHalfClose();

    assertThat(db.set).containsExactly(Database.READ_CONSISTENCY.LINEARIZABLE + "@-1");
  }

  @Test
  void withoutAHeaderOrAConfiguredConsistencyNothingIsSet() {
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(1);
    final ServerCall.Listener<String> listener = start(new RecordingCall(), new Metadata(),
        c -> GrpcReadConsistencyInterceptor.current().applyTo(db, null));
    listener.onHalfClose();

    assertThat(db.set).isEmpty();
  }

  /**
   * Issue #14725: the level of a call that names none is {@code arcadedb.ha.readConsistency} of the SERVER, a SCOPE.SERVER
   * setting the configuration of a database never holds. Read from the database, an operator's value never reached a gRPC read.
   */
  @Test
  void theConfiguredConsistencyIsTheOneOfTheServerNotOfTheDatabase() {
    final FakeReplicatedDatabase ha = new FakeReplicatedDatabase(1);
    final ContextConfiguration ofTheDatabase = configured("eventual");
    final Database database = (Database) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] { Database.class, HAReplicatedDatabase.class }, (proxy, method, args) -> {
          if (method.getDeclaringClass() == HAReplicatedDatabase.class)
            return method.invoke(ha, args);
          if (method.getName().equals("getConfiguration"))
            return ofTheDatabase;
          throw new UnsupportedOperationException(method.getName());
        });

    final ServerCall.Listener<String> listener = start(new RecordingCall(), new Metadata(),
        c -> GrpcReadConsistencyInterceptor.current().applyTo(database, configured("linearizable")));
    listener.onHalfClose();

    assertThat(ha.set).containsExactly(Database.READ_CONSISTENCY.LINEARIZABLE + "@-1");
  }

  /**
   * Issue #14725: a handle resolved before the HA plugin wrapped the database (a transaction begun while the node was starting
   * holds one to its end) was built around the plain instance, and runs its statements through the replicated one the embedded
   * database is served through now. The consistency of a call is applied there, and the gate no longer refuses it.
   */
  @Test
  void aHandleBuiltAroundThePlainInstanceReachesTheWrapperTheDatabaseIsServedThroughNow() {
    final FakeReplicatedDatabase ha = new FakeReplicatedDatabase(1);
    final AtomicReference<DatabaseInternal> servedThrough = new AtomicReference<>();
    final DatabaseInternal embedded = internal((self, method) -> switch (method) {
      case "getWrappedDatabaseInstance" -> servedThrough.get() != null ? servedThrough.get() : self;
      case "getEmbedded" -> self;
      default -> throw new UnsupportedOperationException(method);
    });
    final DatabaseInternal handle = internal((self, method) -> switch (method) {
      case "getWrappedDatabaseInstance", "getEmbedded" -> embedded;
      default -> throw new UnsupportedOperationException(method);
    });
    final GrpcReadConsistencyInterceptor.ReadConsistency linearizable = state("linearizable", null);

    // The HA plugin has not wrapped the database yet: plain, and refused
    assertThatThrownBy(
        () -> GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(linearizable, handle, true, configured("eventual")))
        .isInstanceOf(StatusRuntimeException.class);

    servedThrough.set((DatabaseInternal) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] { DatabaseInternal.class, HAReplicatedDatabase.class }, (proxy, method, args) -> {
          if (method.getDeclaringClass() == HAReplicatedDatabase.class)
            return method.invoke(ha, args);
          throw new UnsupportedOperationException(method.getName());
        }));

    assertThatCode(
        () -> GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(linearizable, handle, true, configured("eventual")))
        .doesNotThrowAnyException();
    linearizable.applyTo(handle, configured("eventual"));
    assertThat(ha.set).containsExactly(Database.READ_CONSISTENCY.LINEARIZABLE + "@-1");
  }

  /** A database that answers only the methods {@code answers} knows, given itself and the name of the method. */
  private DatabaseInternal internal(final BiFunction<DatabaseInternal, String, Object> answers) {
    return (DatabaseInternal) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { DatabaseInternal.class },
        (proxy, method, args) -> answers.apply((DatabaseInternal) proxy, method.getName()));
  }

  /** The rule is HTTP's, applied to what the call sent: its level or else the default of the server, and its bookmark. */
  @Test
  void aCallNeedsTheRaftLogByItsLevelOrTheDefaultOfTheServerAndItsBookmark() {
    assertThat(state("linearizable", null).needsTheRaftLog(configured("eventual"))).isTrue();
    assertThat(state(null, null).needsTheRaftLog(configured("linearizable"))).isTrue();
    assertThat(state("read_your_writes", "5").needsTheRaftLog(configured("eventual"))).isTrue();
    assertThat(state(null, "0").needsTheRaftLog(configured("read_your_writes"))).isTrue();

    assertThat(state("read_your_writes", null).needsTheRaftLog(configured("linearizable"))).isFalse();
    assertThat(state(null, null).needsTheRaftLog(configured("read_your_writes"))).isFalse();
    assertThat(state("eventual", "5").needsTheRaftLog(configured("linearizable"))).isFalse();
    assertThat(state(null, "5").needsTheRaftLog(configured("eventual"))).isFalse();
  }

  /**
   * Issue #14725: the gate refuses only inside the window and only on a database that is not replicated. A call that runs
   * outside the interceptor has no state: it named no level and no bookmark, so the default of the server decides.
   */
  @Test
  void theGateRefusesOnlyAPlainDatabaseWhileTheWrapperIsPending() {
    final Database plain = (Database) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { Database.class },
        (proxy, method, args) -> {
          throw new UnsupportedOperationException(method.getName());
        });
    final Database replicated = (Database) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] { Database.class, HAReplicatedDatabase.class }, (proxy, method, args) -> {
          throw new UnsupportedOperationException(method.getName());
        });
    final GrpcReadConsistencyInterceptor.ReadConsistency linearizable = state("linearizable", null);

    assertThatThrownBy(
        () -> GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(linearizable, plain, true, configured("eventual")))
        .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
          assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
          assertThat(e.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).isEqualTo(NeedRetryException.class.getName());
        });
    assertThatThrownBy(() -> GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(null, plain, true, configured("linearizable")))
        .isInstanceOf(StatusRuntimeException.class);

    assertThatCode(() -> {
      GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(linearizable, plain, false, configured("linearizable"));
      GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(linearizable, replicated, true, configured("linearizable"));
      GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(state("eventual", "5"), plain, true, configured("linearizable"));
      GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(null, plain, true, configured("read_your_writes"));
    }).doesNotThrowAnyException();
  }

  /**
   * The refusal travels as the status it was raised with: the mapper every handler answers through passes it on with its
   * trailer, and the client rebuilds the retryable type from that trailer.
   */
  @Test
  void theRefusalKeepsItsStatusAndItsTrailerThroughTheErrorMapper() {
    final StatusRuntimeException mapped = GrpcErrorMapper.toStatusRuntimeException(
        new ExecutionException(GrpcReadConsistencyInterceptor.startingRefusal()), "executeQuery", null, true);

    assertThat(mapped.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(mapped.getStatus().getDescription()).isEqualTo(HAReadConsistency.STARTING_REFUSAL);
    assertThat(mapped.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).isEqualTo(NeedRetryException.class.getName());
  }

  /** A node that is starting turns such calls away by the hundred: none of them is a server fault worth a stack trace. */
  @Test
  void theRefusalIsNotLoggedAsAServerFault() {
    assertThat(GrpcErrorMapper.failureLevel(GrpcReadConsistencyInterceptor.startingRefusal())).isEqualTo(Level.FINE);
  }

  private static GrpcReadConsistencyInterceptor.ReadConsistency state(final String consistency, final String readAfter) {
    return new GrpcReadConsistencyInterceptor.ReadConsistency(GrpcReadConsistencyInterceptor.parseConsistency(consistency),
        GrpcReadConsistencyInterceptor.parseReadAfter(readAfter));
  }

  /** The configuration of a server whose default read consistency is {@code level}. */
  private static ContextConfiguration configured(final String level) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_READ_CONSISTENCY, level);
    return configuration;
  }

  @Test
  void workHandedToAnotherThreadClearsWhatItSetThere() throws Exception {
    // A bidirectional stream resolves its database on a thread of its own, where no listener callback runs
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(1);
    final AtomicReference<Context> callContext = new AtomicReference<>();
    final ServerCall.Listener<String> listener = start(new RecordingCall(), new Metadata(), c -> callContext.set(Context.current()));
    listener.onHalfClose();
    final int clearedByCallbacks = db.cleared;

    final Thread other = new Thread(callContext.get().wrap(GrpcReadConsistencyInterceptor.clearingAfter(
        () -> GrpcReadConsistencyInterceptor.current().applyTo(db, "linearizable"))));
    other.start();
    other.join();

    assertThat(db.set).containsExactly(Database.READ_CONSISTENCY.LINEARIZABLE + "@-1");
    assertThat(db.cleared).isEqualTo(clearedByCallbacks + 1);
  }

  @Test
  void theBookmarkCoversAWriteTheCallsOwnThreadMadeAheadOfItsApply() {
    // A write acknowledged at 25 while this node has applied up to 17 (the wait for its apply ran out): the answer is 25, as HTTP's
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(17);
    final RecordingCall call = new RecordingCall();

    final ServerCall.Listener<String> listener = start(call, new Metadata(), c -> {
      GrpcReadConsistencyInterceptor.current().applyTo(db, null);
      db.writeCommittedAt(25);
      c.sendHeaders(new Metadata());
      c.close(Status.OK, new Metadata());
    });
    listener.onHalfClose();

    assertThat(call.sentHeaders.get(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isEqualTo("25");
  }

  @Test
  void theBookmarkCoversAWriteMadeOnAnotherThreadOfTheCall() throws Exception {
    // A commit runs on the transaction's own thread, and the response is written by the call's: the write must travel with the call
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(17);
    final RecordingCall call = new RecordingCall();
    final AtomicReference<Context> callContext = new AtomicReference<>();
    final AtomicReference<ServerCall<String, String>> serverCall = new AtomicReference<>();
    final ServerCall.Listener<String> listener = start(call, new Metadata(), c -> {
      GrpcReadConsistencyInterceptor.current().bind(db);
      callContext.set(Context.current());
      serverCall.set(c);
    });
    listener.onHalfClose();

    final Thread transactionThread = new Thread(callContext.get().wrap(GrpcReadConsistencyInterceptor.clearingAfter(() -> db.writeCommittedAt(25))));
    transactionThread.start();
    transactionThread.join();
    assertThat(db.writeCommittedOnThisThread()).as("guard: the call's thread made no write itself").isEqualTo(-1L);

    serverCall.get().sendHeaders(new Metadata());
    assertThat(call.sentHeaders.get(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isEqualTo("25");
  }

  @Test
  void aWriteBelowTheAppliedIndexLeavesTheAppliedIndexTheBookmark() {
    final FakeReplicatedDatabase db = new FakeReplicatedDatabase(30);
    final RecordingCall call = new RecordingCall();

    final ServerCall.Listener<String> listener = start(call, new Metadata(), c -> {
      GrpcReadConsistencyInterceptor.current().applyTo(db, null);
      db.writeCommittedAt(25);
      c.sendHeaders(new Metadata());
    });
    listener.onHalfClose();

    assertThat(call.sentHeaders.get(GrpcReadConsistencyInterceptor.COMMIT_INDEX_HEADER)).isEqualTo("30");
  }

  @Test
  void outsideACallThereIsNoState() {
    assertThat(GrpcReadConsistencyInterceptor.current()).isNull();
  }

  /** Starts a call through the interceptor whose listener runs {@code onCallback} in {@code onMessage} and {@code onHalfClose}. */
  private static ServerCall.Listener<String> start(final RecordingCall call, final Metadata headers,
      final Consumer<ServerCall<String, String>> onCallback) {
    final ServerCallHandler<String, String> handler = (c, h) -> new ServerCall.Listener<>() {
      @Override
      public void onMessage(final String message) {
        onCallback.accept(c);
      }

      @Override
      public void onHalfClose() {
        onCallback.accept(c);
      }
    };
    return new GrpcReadConsistencyInterceptor().interceptCall(call, headers, handler);
  }

  private static final class RecordingCall extends ServerCall<String, String> {
    Metadata sentHeaders;
    Status   closedWith;
    Metadata closedTrailers;

    @Override
    public void request(final int numMessages) {
    }

    @Override
    public void sendHeaders(final Metadata headers) {
      sentHeaders = headers;
    }

    @Override
    public void sendMessage(final String message) {
    }

    @Override
    public void close(final Status status, final Metadata trailers) {
      closedWith = status;
      closedTrailers = trailers;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public Attributes getAttributes() {
      return Attributes.EMPTY;
    }

    @Override
    public MethodDescriptor<String, String> getMethodDescriptor() {
      return null;
    }
  }

  private static final class FakeReplicatedDatabase implements HAReplicatedDatabase {
    private final long                appliedIndex;
    private final List<String>        set      = new ArrayList<>();
    // The index a write made on a thread is committed at, per thread, as RaftReplicatedDatabase keeps it
    private final ThreadLocal<long[]> written  = ThreadLocal.withInitial(() -> new long[] { -1 });
    private       int                 cleared;

    FakeReplicatedDatabase(final long appliedIndex) {
      this.appliedIndex = appliedIndex;
    }

    void writeCommittedAt(final long index) {
      written.get()[0] = index;
    }

    long writeCommittedOnThisThread() {
      return written.get()[0];
    }

    @Override
    public void setReadConsistencyContext(final Database.READ_CONSISTENCY consistency, final long readAfterIndex) {
      set.add(consistency + "@" + readAfterIndex);
    }

    @Override
    public void clearReadConsistencyContext() {
      cleared++;
      written.get()[0] = -1;
    }

    @Override
    public long getLastAppliedIndex() {
      return appliedIndex;
    }

    @Override
    public long getCommitIndexBookmark() {
      return Math.max(appliedIndex, written.get()[0]);
    }

    @Override
    public void createInReplicas() {
    }

    @Override
    public void dropInReplicas() {
    }

    @Override
    public HAServerPlugin.QUORUM getQuorum() {
      return null;
    }

    @Override
    public boolean isLeader() {
      return false;
    }

    @Override
    public String getLeaderHttpAddress() {
      return null;
    }
  }
}
