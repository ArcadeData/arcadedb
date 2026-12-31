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
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.utility.FileUtils;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * An {@code InsertStream} or {@code InsertBidirectional} call that holds a transaction of its own counts against the
 * concurrent-transaction caps from its first message to the end of that transaction, and ends when it stays idle for as long
 * as an idle transaction may. A call that holds none, because it writes into a client transaction or stores its rows as they
 * come, takes no slot.
 * <p>
 * The service is driven in process, so each test picks the caps and the callbacks of the calls.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GrpcInsertStreamTransactionSlotTest extends BaseGraphServerTest {
  private static final String   NAME = "GrpcInsertStreamTransactionSlot";
  private static final Duration WAIT = Duration.ofSeconds(30);

  private ArcadeDbGrpcService service;
  /** The threads alive before the service of the test: what another test left behind is not counted. */
  private Set<Thread>         earlierThreads;

  @BeforeEach
  void createDatabase() {
    final ServerDatabase database = getServer(0).createDatabase(NAME, ComponentFile.MODE.READ_WRITE);
    database.getSchema().createDocumentType("Doc");
    database.command("sql", "CREATE PROPERTY Doc.name STRING");
    database.command("sql", "CREATE INDEX ON Doc (name) UNIQUE");
  }

  @AfterEach
  void dropDatabase() {
    if (service != null)
      service.close();
    if (getServer(0).existsDatabase(NAME))
      getServer(0).dropLocalDatabase(getServer(0).getDatabaseForOperator(NAME).getEmbedded(), NAME);
    FileUtils.deleteRecursively(
        new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), NAME));
  }

  // ---- the caps ----

  @Test
  void aBidirectionalInsertTakesASlotUntilItCommits() {
    openService(0, 0, 2);
    final String tx = begin();
    final Outcome<InsertResponse> admitted = new Outcome<>();
    final StreamObserver<InsertRequest> stream = startBidi(admitted, InsertOptions.TransactionMode.PER_STREAM);
    await().atMost(WAIT).until(() -> admitted.answers == 1);
    assertThat(slots()).isEqualTo(2);
    assertThat(streamThreads()).isEqualTo(1);

    final Outcome<InsertResponse> refused = new Outcome<>();
    startBidi(refused, InsertOptions.TransactionMode.PER_STREAM);
    assertRefused(refused);
    assertThat(refused.answers).isZero();
    assertThat(streamThreads()).as("a refused stream has no thread").isEqualTo(1);
    // One budget: a client transaction is refused for the same reason
    final Outcome<BeginTransactionResponse> refusedBegin = new Outcome<>();
    service.beginTransaction(beginRequest(), refusedBegin);
    assertRefused(refusedBegin);
    assertThat(slots()).isEqualTo(2);

    stream.onNext(bidiChunk("a", 1));
    stream.onNext(commit());
    await().atMost(WAIT).until(admitted::isOver);
    assertThat(admitted.error).isNull();
    // Given back before the client is answered, so its next stream finds it
    assertThat(slots()).isEqualTo(1);
    assertThat(rows()).isEqualTo(1);

    final Outcome<InsertResponse> next = new Outcome<>();
    final StreamObserver<InsertRequest> nextStream = startBidi(next, InsertOptions.TransactionMode.PER_BATCH);
    await().atMost(WAIT).until(() -> next.answers == 1);
    nextStream.onCompleted();
    rollback(tx);
    await().atMost(WAIT).until(() -> slots() == 0);
  }

  @Test
  void anInsertStreamTakesASlotUntilItEnds() {
    openService(0, 2, 0);
    final String tx = begin();
    final Outcome<InsertSummary> admitted = new Outcome<>();
    final StreamObserver<InsertChunk> stream = service.insertStream(admitted);
    stream.onNext(firstChunk("a", InsertOptions.TransactionMode.PER_STREAM));
    assertThat(slots()).isEqualTo(2);

    final Outcome<InsertSummary> refused = new Outcome<>();
    final StreamObserver<InsertChunk> refusedStream = service.insertStream(refused);
    refusedStream.onNext(firstChunk("b", InsertOptions.TransactionMode.PER_STREAM));
    assertRefused(refused);
    // What the client had sent already is dropped
    refusedStream.onNext(chunk("c"));
    refusedStream.onCompleted();
    assertThat(refused.answers).isZero();
    assertThat(slots()).isEqualTo(2);

    stream.onNext(chunk("d"));
    stream.onCompleted();
    assertThat(admitted.error).isNull();
    assertThat(admitted.last.getInserted()).isEqualTo(2);
    assertThat(slots()).isEqualTo(1);
    assertThat(rows()).isEqualTo(2);
    rollback(tx);
    assertThat(slots()).isZero();
  }

  @Test
  void aBidirectionalInsertGivesItsSlotBackOnceHoweverItEnds() {
    openService(0, 0, 1);
    final Map<String, BiConsumer<StreamObserver<InsertRequest>, Outcome<InsertResponse>>> ends = new LinkedHashMap<>();
    ends.put("commit", (stream, call) -> stream.onNext(commit()));
    ends.put("rollback", (stream, call) -> stream.onNext(
        InsertRequest.newBuilder().setCommit(Commit.newBuilder().setRollback(true)).build()));
    ends.put("failed commit", (stream, call) -> {
      insert("taken");
      stream.onNext(bidiChunk("taken", 1));
      stream.onNext(commit());
    });
    ends.put("half-close", (stream, call) -> stream.onCompleted());
    ends.put("cancel", (stream, call) -> {
      call.cancelHandler.run();
      stream.onError(Status.CANCELLED.asRuntimeException());
    });
    ends.put("second START", (stream, call) -> stream.onNext(start(InsertOptions.TransactionMode.PER_STREAM)));
    ends.put("chunk out of sequence", (stream, call) -> stream.onNext(bidiChunk("x", 7)));
    ends.put("termination", (stream, call) -> terminate("InsertBidirectional"));

    ends.forEach((how, end) -> {
      final Outcome<InsertResponse> call = new Outcome<>();
      final StreamObserver<InsertRequest> stream = startBidi(call, InsertOptions.TransactionMode.PER_STREAM);
      await(how).atMost(WAIT).until(() -> call.answers == 1);
      assertThat(slots()).as(how).isEqualTo(1);
      end.accept(stream, call);
      await(how).atMost(WAIT).until(() -> slots() == 0);
      // The transport reports the end of a call too: nothing is given back twice
      stream.onCompleted();
      call.cancelHandler.run();
    });

    // A START that opens nothing holds nothing
    final Outcome<InsertResponse> call = new Outcome<>();
    service.insertBidirectional(call).onNext(InsertRequest.newBuilder().setStart(Start.newBuilder().setCredentials(credentials())
        .setOptions(options(InsertOptions.TransactionMode.PER_STREAM).toBuilder().setDatabase("NoSuchDatabase"))).build());
    await().atMost(WAIT).until(() -> call.error != null);
    assertTheOneSlotIsFree();
    await().atMost(WAIT).until(() -> streamThreads() == 0);
  }

  @Test
  void anInsertStreamGivesItsSlotBackOnceHoweverItEnds() {
    openService(0, 0, 1);
    final Map<String, BiConsumer<StreamObserver<InsertChunk>, Outcome<InsertSummary>>> ends = new LinkedHashMap<>();
    ends.put("completed", (stream, call) -> stream.onCompleted());
    ends.put("failed commit", (stream, call) -> {
      insert("taken");
      stream.onNext(chunk("taken"));
      stream.onCompleted();
    });
    ends.put("cancel", (stream, call) -> {
      call.cancelHandler.run();
      stream.onError(Status.CANCELLED.asRuntimeException());
    });
    // Other options in the middle of the stream: its transaction is rolled back, and the stream goes on without one
    ends.put("failed chunk", (stream, call) -> stream.onNext(
        chunk("x").toBuilder().setOptions(options(InsertOptions.TransactionMode.PER_ROW)).build()));
    ends.put("termination", (stream, call) -> {
      terminate("InsertStream");
      call.closeHandler.run();
    });

    int n = 0;
    for (final Map.Entry<String, BiConsumer<StreamObserver<InsertChunk>, Outcome<InsertSummary>>> end : ends.entrySet()) {
      final Outcome<InsertSummary> call = new Outcome<>();
      final StreamObserver<InsertChunk> stream = service.insertStream(call);
      stream.onNext(firstChunk("row" + n++, InsertOptions.TransactionMode.PER_STREAM));
      assertThat(slots()).as(end.getKey()).isEqualTo(1);
      end.getValue().accept(stream, call);
      assertThat(slots()).as(end.getKey()).isZero();
      stream.onCompleted();
      call.closeHandler.run();
    }

    // A first chunk that opens nothing holds nothing
    service.insertStream(new Outcome<>()).onNext(firstChunk("y", InsertOptions.TransactionMode.PER_STREAM).toBuilder()
        .setDatabase("NoSuchDatabase").build());
    assertTheOneSlotIsFree();
  }

  // ---- the calls that hold no transaction of their own ----

  @Test
  void aStreamInAClientTransactionTakesNoSlotOfItsOwn() {
    openService(0, 0, 1);
    final String tx = begin();
    final TransactionContext inTx = TransactionContext.newBuilder().setTransactionId(tx).build();

    final Outcome<InsertResponse> bidi = new Outcome<>();
    final StreamObserver<InsertRequest> bidiStream = service.insertBidirectional(bidi);
    bidiStream.onNext(InsertRequest.newBuilder().setStart(Start.newBuilder().setDatabase(NAME).setCredentials(credentials())
        .setOptions(options(InsertOptions.TransactionMode.PER_STREAM)).setTransaction(inTx)).build());
    await().atMost(WAIT).until(() -> bidi.answers == 1);
    // Nothing is bound to the thread of the stream, so it goes while the client is silent and comes back with a message
    await().atMost(WAIT).until(() -> streamThreads() == 0);
    bidiStream.onNext(bidiChunk("a", 1));
    bidiStream.onNext(commit());
    await().atMost(WAIT).until(bidi::isOver);
    assertThat(bidi.error).isNull();

    final Outcome<InsertSummary> outcome = new Outcome<>();
    final StreamObserver<InsertChunk> stream = service.insertStream(outcome);
    stream.onNext(firstChunk("b", InsertOptions.TransactionMode.PER_STREAM).toBuilder().setTransaction(inTx).build());
    stream.onCompleted();
    assertThat(outcome.last.getInserted()).isEqualTo(1);

    assertThat(slots()).isEqualTo(1);
    final Outcome<CommitTransactionResponse> committed = new Outcome<>();
    service.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(inTx).build(), committed);
    assertThat(committed.last.getCommitted()).isTrue();
    assertThat(rows()).isEqualTo(2);
    assertThat(slots()).isZero();
  }

  @Test
  void aBidirectionalInsertThatStoresItsRowsAsTheyComeGoesOnAcrossThreads() {
    openService(0, 0, 1);
    final String tx = begin();
    final Outcome<InsertResponse> call = new Outcome<>();
    final StreamObserver<InsertRequest> stream = startBidi(call, InsertOptions.TransactionMode.NONE);
    for (int i = 1; i <= 2; i++) {
      final int answered = i;
      await().atMost(WAIT).until(() -> call.answers == answered);
      await().atMost(WAIT).until(() -> streamThreads() == 0);
      stream.onNext(bidiChunk("row" + i, i));
    }
    await().atMost(WAIT).until(() -> call.answers == 3);
    assertThat(call.last.getBatchAck().getInserted()).isEqualTo(1);
    assertThat(rows()).isEqualTo(2);
    await().atMost(WAIT).until(() -> streamThreads() == 0);
    stream.onNext(commit());
    await().atMost(WAIT).until(call::isOver);
    assertThat(call.error).isNull();
    assertThat(call.last.getCommitted().getSummary().getInserted()).isEqualTo(2);
    assertThat(slots()).isEqualTo(1);
    rollback(tx);
  }

  @Test
  void aBidirectionalInsertThatNeverStartsHasNoThread() {
    openService(0, 0, 1);
    final Outcome<InsertResponse> silent = new Outcome<>();
    final StreamObserver<InsertRequest> silentStream = service.insertBidirectional(silent);
    final int requested = silent.requested;
    silentStream.onNext(InsertRequest.getDefaultInstance());
    assertThat(streamThreads()).isZero();
    assertThat(silent.requested).as("the next message is asked for").isEqualTo(requested + 1);
    silentStream.onCompleted();
    assertThat(silent.completed).isTrue();

    final Outcome<InsertResponse> cancelled = new Outcome<>();
    service.insertBidirectional(cancelled).onNext(InsertRequest.getDefaultInstance());
    cancelled.cancelHandler.run();

    final Outcome<InsertResponse> early = new Outcome<>();
    service.insertBidirectional(early).onNext(bidiChunk("a", 1));
    assertThat(Status.fromThrowable(early.error).getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
    assertThat(streamThreads()).isZero();
    assertTheOneSlotIsFree();
  }

  // ---- the idle window ----

  @Test
  void anIdleBidirectionalInsertIsEndedAndRolledBack() {
    openService(500, 0, 1);
    final Outcome<InsertResponse> call = new Outcome<>();
    final StreamObserver<InsertRequest> stream = startBidi(call, InsertOptions.TransactionMode.PER_STREAM);
    stream.onNext(bidiChunk("a", 1));
    await().atMost(WAIT).until(() -> call.error != null);
    assertThat(call.answers).as("the chunk was answered before").isEqualTo(2);
    assertIdle(call);
    assertThat(slots()).isZero();

    // The client that wakes up now finds the call over
    stream.onNext(commit());
    assertThat(call.answers).isEqualTo(2);
    assertThat(rows()).isZero();
    await().atMost(WAIT).until(() -> streamThreads() == 0);
    assertTheOneSlotIsFree();
  }

  @Test
  void anIdleInsertStreamIsEndedAndRolledBack() {
    openService(500, 0, 1);
    final Outcome<InsertSummary> call = new Outcome<>();
    final StreamObserver<InsertChunk> stream = service.insertStream(call);
    stream.onNext(firstChunk("a", InsertOptions.TransactionMode.PER_STREAM));
    await().atMost(WAIT).until(() -> call.error != null);
    assertIdle(call);
    assertThat(slots()).isZero();

    stream.onNext(chunk("b"));
    stream.onCompleted();
    assertThat(call.answers).isZero();
    assertThat(rows()).isZero();
    assertTheOneSlotIsFree();
  }

  @Test
  void aBidirectionalInsertWithWorkToDoIsNotIdle() throws Exception {
    openService(200, 0, 1);
    final CountDownLatch answering = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    final Outcome<InsertResponse> call = new Outcome<>() {
      @Override
      public void onNext(final InsertResponse value) {
        super.onNext(value);
        if (value.hasStarted())
          try {
            answering.countDown();
            goOn.await(60, TimeUnit.SECONDS);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
      }
    };
    // The START is held in the middle for several idle windows, with the rest of the session waiting behind it
    final StreamObserver<InsertRequest> stream = startBidi(call, InsertOptions.TransactionMode.PER_STREAM);
    assertThat(answering.await(30, TimeUnit.SECONDS)).isTrue();
    stream.onNext(bidiChunk("a", 1));
    stream.onNext(commit());
    Thread.sleep(1_000);
    goOn.countDown();

    await().atMost(WAIT).until(call::isOver);
    assertThat(call.error).isNull();
    assertThat(rows()).isEqualTo(1);
  }

  // ---------------------------------------------------------------------------------------------------------------

  /** A service with these bounds, 0 for none. The idle window is checked every 50 ms. */
  private void openService(final long maxIdleMs, final int maxTransactions, final int maxTransactionsPerPrincipal) {
    service = new ArcadeDbGrpcService(getDatabaseName(), getServer(0), maxIdleMs, 0, 50, maxTransactions,
        maxTransactionsPerPrincipal);
    earlierThreads = Thread.getAllStackTraces().keySet();
  }

  private int slots() {
    return service.getTransactionCountForPrincipal("root");
  }

  /** With a cap of one: free, and only once. */
  private void assertTheOneSlotIsFree() {
    await().atMost(WAIT).until(() -> slots() == 0);
    assertThat(service.tryReserveTransactionSlot("root")).isTrue();
    assertThat(service.tryReserveTransactionSlot("root")).isFalse();
    service.releaseTransactionSlot("root");
  }

  private long streamThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().startsWith("grpc-bidi-stream-") && !earlierThreads.contains(t)).count();
  }

  private static void assertRefused(final Outcome<?> call) {
    assertThat(call.error).as("the call is refused").isNotNull();
    assertThat(Status.fromThrowable(call.error).getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  private static void assertIdle(final Outcome<?> call) {
    final Status status = Status.fromThrowable(call.error);
    assertThat(status.getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
    assertThat(status.getDescription()).contains("idle").contains(GlobalConfiguration.GRPC_TX_MAX_IDLE_MS.getKey());
  }

  private void terminate(final String rpc) {
    for (final RunningQuery query : getServer(0).getRunningQueries().getRunning())
      if (query.getText() != null && query.getText().startsWith(rpc))
        query.terminate("root");
  }

  private long rows() {
    return getServer(0).getDatabaseForOperator(NAME).query("sql", "SELECT count(*) AS c FROM Doc").next().<Long>getProperty("c");
  }

  private void insert(final String name) {
    getServer(0).getDatabaseForOperator(NAME).command("sql", "UPDATE Doc SET name = ? UPSERT WHERE name = ?", name, name);
  }

  private static DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private static BeginTransactionRequest beginRequest() {
    return BeginTransactionRequest.newBuilder().setDatabase(NAME).setCredentials(credentials()).build();
  }

  private String begin() {
    final Outcome<BeginTransactionResponse> outcome = new Outcome<>();
    service.beginTransaction(beginRequest(), outcome);
    assertThat(outcome.error).isNull();
    return outcome.last.getTransactionId();
  }

  private void rollback(final String tx) {
    final Outcome<RollbackTransactionResponse> outcome = new Outcome<>();
    service.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials())
        .setTransaction(TransactionContext.newBuilder().setTransactionId(tx)).build(), outcome);
    assertThat(outcome.error).isNull();
  }

  private static InsertOptions options(final InsertOptions.TransactionMode mode) {
    return InsertOptions.newBuilder().setTargetClass("Doc").setTransactionMode(mode).setDatabase(NAME)
        .setCredentials(credentials()).build();
  }

  private static GrpcRecord row(final String name) {
    return GrpcRecord.newBuilder().putProperties("name", GrpcValue.newBuilder().setStringValue(name).build()).build();
  }

  private static InsertChunk firstChunk(final String name, final InsertOptions.TransactionMode mode) {
    return InsertChunk.newBuilder().setDatabase(NAME).setCredentials(credentials()).setOptions(options(mode)).addRows(row(name))
        .build();
  }

  private static InsertChunk chunk(final String name) {
    return InsertChunk.newBuilder().addRows(row(name)).build();
  }

  private StreamObserver<InsertRequest> startBidi(final Outcome<InsertResponse> outcome, final InsertOptions.TransactionMode mode) {
    final StreamObserver<InsertRequest> stream = service.insertBidirectional(outcome);
    stream.onNext(start(mode));
    return stream;
  }

  private static InsertRequest start(final InsertOptions.TransactionMode mode) {
    return InsertRequest.newBuilder()
        .setStart(Start.newBuilder().setDatabase(NAME).setCredentials(credentials()).setOptions(options(mode))).build();
  }

  private static InsertRequest bidiChunk(final String name, final long seq) {
    return InsertRequest.newBuilder().setChunk(InsertChunk.newBuilder().setChunkSeq(seq).addRows(row(name))).build();
  }

  private static InsertRequest commit() {
    return InsertRequest.newBuilder().setCommit(Commit.newBuilder().setCommit(true)).build();
  }

  /** What the client of a call sees, and the handlers the transport would run. */
  private static class Outcome<T> extends ServerCallStreamObserver<T> {
    volatile T         last;
    volatile int       answers;
    volatile Throwable error;
    volatile boolean   completed;
    volatile int       requested;
    volatile Runnable  cancelHandler = () -> {
    };
    volatile Runnable  closeHandler  = () -> {
    };

    boolean isOver() {
      return completed || error != null;
    }

    @Override
    public void onNext(final T value) {
      last = value;
      answers++;
    }

    @Override
    public void onError(final Throwable t) {
      error = t;
    }

    @Override
    public void onCompleted() {
      completed = true;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public void setOnCancelHandler(final Runnable onCancelHandler) {
      cancelHandler = onCancelHandler;
    }

    @Override
    public void setOnCloseHandler(final Runnable onCloseHandler) {
      closeHandler = onCloseHandler;
    }

    @Override
    public void setCompression(final String compression) {
    }

    @Override
    public boolean isReady() {
      return true;
    }

    @Override
    public void setOnReadyHandler(final Runnable onReadyHandler) {
    }

    @Override
    public void request(final int count) {
      requested += count;
    }

    @Override
    public void setMessageCompression(final boolean enable) {
    }

    @Override
    public void disableAutoInboundFlowControl() {
    }
  }
}
