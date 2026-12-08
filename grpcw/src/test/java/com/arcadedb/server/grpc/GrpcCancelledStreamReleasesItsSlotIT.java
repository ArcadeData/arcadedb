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
import com.arcadedb.database.Database;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A server-streaming call the client cancels stops on the server at once. The handler runs inside the call's half-close
 * callback, and gRPC delivers the cancel handler on the same serialized executor, so the cancel was only seen once the stream
 * was over: the stream went on waiting for the transport until arcadedb.server.grpcStreamWriteTimeoutMs, with its worker
 * thread, its result set and its query admission slot. arcadedb.queryMaxConcurrent cancelled streams then made every remote
 * query, HTTP included, wait in the admission queue.
 * <p>
 * Every case reads the first batch and nothing more, so the server is blocked on the transport with the stream listed, and
 * proves that before it cancels: a stream that had already ended could not show anything. The write timeout is
 * raised far above the waits of these tests, so a stream still listed a few seconds after its client cancelled can only be one
 * that did not see the cancel.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class GrpcCancelledStreamReleasesItsSlotIT extends BaseGrpcServerTest {
  private static final String DOCUMENT_TYPE   = "Many";
  private static final String UNCOMMITTED_PAD = "only the transaction has this row";
  private static final String SERIES          = "Samples";
  // The streams are far larger than what a transport takes without its reader: its flow-control window grows to 8 MiB at most
  private static final int    ROWS            = 20_000;
  private static final int    PAD_LENGTH      = 1_000;
  private static final int    SERIES_FIELDS   = 64;
  /** About 16 s on one core when left alone, all of it inside one aggregation. */
  private static final String LONG_CYPHER     =
      "UNWIND range(1, 10000) AS i UNWIND range(1, 10000) AS j RETURN sum(sin(toFloat(i * j))) AS total";

  private final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();

  private ManagedChannel                          channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
    GlobalConfiguration.SERVER_GRPC_STREAM_WRITE_TIMEOUT_MS.setValue(120_000L);
  }

  @BeforeEach
  void setupGrpcClient() {
    final Database db = getServerDatabase(0, getDatabaseName());
    db.getSchema().createDocumentType(DOCUMENT_TYPE);
    db.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        db.newDocument(DOCUMENT_TYPE).set("i", i, "pad", "x".repeat(PAD_LENGTH)).save();
    });

    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    stub = ArcadeDbServiceGrpc.newStub(channel).withInterceptors(authentication());
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    try {
      if (channel != null) {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
      }
    } finally {
      GlobalConfiguration.SERVER_GRPC_STREAM_WRITE_TIMEOUT_MS.reset();
    }
  }

  @Test
  void aCancelledStreamQueryStopsAndLeavesNoRunningQuery() throws Exception {
    final int baseline = gate.getRunning();
    final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, null), client);

    cancelAndAssertTheStreamIsGone(client, baseline);
  }

  /**
   * Inside a client-managed transaction the stream runs on the transaction's own thread while the handler waits for it: the
   * producer reads the same flag, so it has to see the cancel as well. The first batch must hold a row only the transaction
   * has, or a stream that ignored the transaction would pass this test on a gRPC worker.
   */
  @Test
  void aCancelledStreamQueryInsideATransactionStopsAndLeavesNoRunningQuery() throws Exception {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = ArcadeDbServiceGrpc.newBlockingStub(channel)
        .withInterceptors(authentication());
    final TransactionContext transaction = TransactionContext.newBuilder()
        .setTransactionId(blocking.beginTransaction(
            BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build()).getTransactionId())
        .setDatabase(getDatabaseName())
        .build();
    try {
      blocking.executeCommand(ExecuteCommandRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setTransaction(transaction)
          .setCommand("INSERT INTO " + DOCUMENT_TYPE + " SET i = -1, pad = '" + UNCOMMITTED_PAD + "'")
          .build());

      final int baseline = gate.getRunning();
      final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
      stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE + " ORDER BY i", transaction), client);

      cancelAndAssertTheStreamIsGone(client, baseline);
      assertThat(client.first.getRecords(0).getPropertiesMap().get("pad").getStringValue())
          .as("the first batch holds the row only the transaction has: the stream read inside the transaction")
          .isEqualTo(UNCOMMITTED_PAD);
    } catch (final Throwable failure) {
      // A stream that did not stop still holds the transaction's thread and the rollback queues behind it: the rollback is
      // bounded and its own failure never replaces the one the test reports
      try {
        rollback(blocking, transaction);
      } catch (final RuntimeException e) {
        failure.addSuppressed(e);
      }
      throw failure;
    }
    rollback(blocking, transaction);
  }

  // Regression: #14732
  /**
   * A client that closes a stream it has not read to its end gives up on a read, which leaves nothing half applied in its
   * transaction: the stream stops and frees its slot, and the transaction stays open, so the write made before the stream is
   * committed. The Java client cancels a stream it closes early, so ending the transaction here lost every
   * {@code try (rs = queryStream(...)) { rs.next(); }} inside {@code begin()}.
   */
  @Test
  void aCancelledStreamQueryKeepsItsTransactionAndTheEarlierWriteCommits() throws Exception {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = blockingStub();
    final TransactionContext transaction = beginWithMarker(blocking);

    final int baseline = gate.getRunning();
    final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE + " ORDER BY i", transaction), client);
    cancelAndAssertTheStreamIsGone(client, baseline);

    assertThat(countMarkers(blocking, transaction)).as("the transaction still answers, and still holds its write").isEqualTo(1);
    assertThat(commit(blocking, transaction).getCommitted()).as("the cancelled read did not end the transaction").isTrue();
    assertThat(countMarkers(blocking, null)).as("the write made before the stream is committed").isEqualTo(1);
  }

  // Regression: #14732
  /**
   * A read whose deadline expires while it waits behind a stream of the same transaction is a read its client gave up on, like
   * a cancelled one: the transaction stays open and commits the write made before both.
   */
  @Test
  void aReadWhoseDeadlineExpiresBehindAStreamKeepsTheTransaction() throws Exception {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = blockingStub();
    final TransactionContext transaction = beginWithMarker(blocking);

    final int baseline = gate.getRunning();
    final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE + " ORDER BY i", transaction), client);
    assertThat(client.firstMessage.await(30, TimeUnit.SECONDS)).as("the stream answered a first batch").isTrue();

    // The stream holds the transaction's thread, so this read waits behind it until its deadline expires
    assertThatThrownBy(() -> blocking.withDeadlineAfter(1, TimeUnit.SECONDS).executeQuery(ExecuteQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setTransaction(transaction)
        .setQuery("SELECT 1")
        .build())).satisfies(
        e -> assertThat(((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED));

    client.cancel();
    awaitNothingRunning(baseline, Duration.ofSeconds(10));

    assertThat(commit(blocking, transaction).getCommitted()).as("the read the client gave up on did not end the transaction")
        .isTrue();
    assertThat(countMarkers(blocking, null)).as("the write made before the reads is committed").isEqualTo(1);
  }

  // Regression: #14732
  /**
   * The same statement as {@link #aCommandWhoseDeadlineExpiresStillEndsTheTransaction()}, sent as a query: a read stopped
   * inside the engine, where it fails with the termination rather than returning, still keeps the transaction its client gave
   * up on.
   */
  @Test
  void aQueryWhoseDeadlineExpiresInsideTheEngineKeepsTheTransaction() throws Exception {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = blockingStub();
    final TransactionContext transaction = beginWithMarker(blocking);
    final int baseline = gate.getRunning();

    assertThatThrownBy(() -> blocking.withDeadlineAfter(1, TimeUnit.SECONDS).executeQuery(ExecuteQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setTransaction(transaction)
        .setLanguage("opencypher")
        .setQuery(LONG_CYPHER)
        .build())).satisfies(
        e -> assertThat(((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED));
    awaitNothingRunning(baseline, Duration.ofSeconds(30));

    assertThat(commit(blocking, transaction).getCommitted()).as("the read the client gave up on did not end the transaction")
        .isTrue();
    assertThat(countMarkers(blocking, null)).as("the write made before the read is committed").isEqualTo(1);
  }

  // Regression: #14732
  /**
   * A statement sent as a command may write, so a client that gives up on it still ends its transaction (issue #9689): what it
   * left half applied must not be published by a later commit, and neither is the write made before it.
   */
  @Test
  void aCommandWhoseDeadlineExpiresStillEndsTheTransaction() throws Exception {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = blockingStub();
    final TransactionContext transaction = beginWithMarker(blocking);
    final int baseline = gate.getRunning();

    assertThatThrownBy(() -> blocking.withDeadlineAfter(1, TimeUnit.SECONDS).executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setTransaction(transaction)
        .setLanguage("opencypher")
        .setCommand(LONG_CYPHER)
        .build())).satisfies(
        e -> assertThat(((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED));
    // the statement stops at its next check, and only the end of the statement ends the transaction
    awaitNothingRunning(baseline, Duration.ofSeconds(30));

    assertThat(commit(blocking, transaction).getCommitted()).as("the command the client gave up on ended the transaction")
        .isFalse();
    assertThat(countMarkers(blocking, null)).as("nothing of the ended transaction is published").isZero();
  }

  // Regression: #14732
  /**
   * Only the client of the call giving up keeps the transaction: a read anybody else terminates still ends it (issue #9689).
   * The stream is terminated here under a name that reads exactly as the one recorded for a client that gave up, which a user
   * may well be called: that text does not tell who stopped the read. The client cancels afterwards, and the first terminate
   * is the one that counts.
   */
  @Test
  void aStreamTerminatedUnderTheNameOfAClientThatGaveUpStillEndsTheTransaction() throws Exception {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = blockingStub();
    final TransactionContext transaction = beginWithMarker(blocking);

    final int baseline = gate.getRunning();
    final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE + " ORDER BY i", transaction), client);
    assertThat(client.firstMessage.await(30, TimeUnit.SECONDS)).as("the stream answered a first batch").isTrue();

    final List<RunningQuery> running = getServer(0).getRunningQueries().getRunning();
    assertThat(running).as("the stream is still running when it is terminated").hasSize(1);
    assertThat(running.getFirst().terminate("client (call cancelled)")).as("the stream had not been terminated before").isTrue();

    // The stream waits for its client, where it sees a cancel: by then it is a statement somebody else has terminated
    client.cancel();
    assertThat(client.closed.await(30, TimeUnit.SECONDS)).as("the client saw its call end").isTrue();
    awaitNothingRunning(baseline, Duration.ofSeconds(10));

    assertThat(commit(blocking, transaction).getCommitted()).as("the read somebody else terminated ended the transaction").isFalse();
    assertThat(countMarkers(blocking, null)).as("nothing of the ended transaction is published").isZero();
  }

  @Test
  void aCancelledTimeSeriesQueryStopsAndLeavesNoRunningQuery() throws Exception {
    createSeries();

    final int baseline = gate.getRunning();
    final StalledClient<TimeSeriesQueryRequest, TimeSeriesQueryResult> client = new StalledClient<>();
    stub.timeSeriesQuery(TimeSeriesQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setType(SERIES)
        .setBatchSize(10)
        .build(), client);

    cancelAndAssertTheStreamIsGone(client, baseline);
  }

  // Regression: #15259
  /**
   * A terminate of a stream that waits for its client stops it at once, as a client cancel does: the wait for the transport read
   * only the cancel, so the stream stayed listed, with its worker thread and its result set, until the write timeout.
   */
  @Test
  void aTerminatedStreamQueryWaitingForItsClientStopsWithoutACancel() throws Exception {
    final int baseline = gate.getRunning();
    final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, null), client);

    terminateAndAssertTheStreamIsGone(client, baseline);
  }

  // Regression: #15259
  /** The same with every row in hand before the first batch leaves: the wait for the client is the only work left. */
  @Test
  void aTerminatedMaterializedStreamQueryWaitingForItsClientStopsWithoutACancel() throws Exception {
    final int baseline = gate.getRunning();
    final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, null).toBuilder()
        .setRetrievalMode(StreamQueryRequest.RetrievalMode.MATERIALIZE_ALL).build(), client);

    terminateAndAssertTheStreamIsGone(client, baseline);
  }

  // Regression: #15259
  /**
   * Inside a client-managed transaction the waiting stream holds the transaction's thread: the terminate stops it, and, being a
   * terminate by somebody else than the client of the call, ends the transaction (issue #9689), so the commit queued behind it
   * is told the transaction is gone at once instead of after the write timeout.
   */
  @Test
  void aTerminatedStreamQueryInsideATransactionStopsWithoutACancelAndEndsTheTransaction() throws Exception {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = blockingStub();
    final TransactionContext transaction = beginWithMarker(blocking);

    final int baseline = gate.getRunning();
    final StalledClient<StreamQueryRequest, QueryResult> client = new StalledClient<>();
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE + " ORDER BY i", transaction), client);
    terminateAndAssertTheStreamIsGone(client, baseline);

    assertThat(commit(blocking, transaction).getCommitted()).as("the read somebody else terminated ended the transaction").isFalse();
    assertThat(countMarkers(blocking, null)).as("nothing of the ended transaction is published").isZero();
  }

  // Regression: #15259
  @Test
  void aTerminatedTimeSeriesQueryWaitingForItsClientStopsWithoutACancel() throws Exception {
    createSeries();

    final int baseline = gate.getRunning();
    final StalledClient<TimeSeriesQueryRequest, TimeSeriesQueryResult> client = new StalledClient<>();
    stub.timeSeriesQuery(TimeSeriesQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setType(SERIES)
        .setBatchSize(10)
        .build(), client);

    terminateAndAssertTheStreamIsGone(client, baseline);
  }

  private StreamQueryRequest streamQuery(final String query, final TransactionContext transaction) {
    final StreamQueryRequest.Builder request = StreamQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setQuery(query)
        .setBatchSize(10);
    if (transaction != null)
      request.setTransaction(transaction);
    return request.build();
  }

  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blockingStub() {
    return ArcadeDbServiceGrpc.newBlockingStub(channel).withInterceptors(authentication());
  }

  /** Begins a transaction and writes in it the row {@link #countMarkers} counts. */
  private TransactionContext beginWithMarker(final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking) {
    final TransactionContext transaction = TransactionContext.newBuilder()
        .setTransactionId(blocking.beginTransaction(
            BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build()).getTransactionId())
        .setDatabase(getDatabaseName())
        .build();
    blocking.executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setTransaction(transaction)
        .setCommand("INSERT INTO " + DOCUMENT_TYPE + " SET i = -1, pad = '" + UNCOMMITTED_PAD + "'")
        .build());
    return transaction;
  }

  /** The rows the marker write stored, read inside {@code transaction}, or outside any when it is null. */
  private long countMarkers(final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking, final TransactionContext transaction) {
    final ExecuteQueryRequest.Builder request = ExecuteQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setQuery("SELECT count(*) AS c FROM " + DOCUMENT_TYPE + " WHERE i = -1");
    if (transaction != null)
      request.setTransaction(transaction);
    return blocking.withDeadlineAfter(30, TimeUnit.SECONDS).executeQuery(request.build()).getResults(0).getRecords(0)
        .getPropertiesMap().get("c").getInt64Value();
  }

  private CommitTransactionResponse commit(final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking,
      final TransactionContext transaction) {
    return blocking.withDeadlineAfter(30, TimeUnit.SECONDS).commitTransaction(
        CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(transaction).build());
  }

  private void rollback(final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking, final TransactionContext transaction) {
    blocking.withDeadlineAfter(10, TimeUnit.SECONDS).rollbackTransaction(
        RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(transaction).build());
  }

  /** A series of {@code ROWS} points of {@code SERIES_FIELDS} double fields, a stream of many MB, written in chunks. */
  private void createSeries() {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking = ArcadeDbServiceGrpc.newBlockingStub(channel)
        .withInterceptors(authentication());

    final StringBuilder fields = new StringBuilder();
    for (int f = 0; f < SERIES_FIELDS; f++)
      fields.append(f > 0 ? ", " : "").append("f").append(f).append(" DOUBLE");
    blocking.executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setCommand("CREATE TIMESERIES TYPE " + SERIES + " TIMESTAMP ts TAGS (host STRING) FIELDS (" + fields + ")")
        .build());

    final long base = 1_700_000_000_000L;
    final int chunk = 1_000;
    for (int from = 0; from < ROWS; from += chunk) {
      final TimeSeriesWriteRequest.Builder write = TimeSeriesWriteRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setType(SERIES);
      for (int i = from; i < from + chunk; i++) {
        final TimeSeriesPoint.Builder point = TimeSeriesPoint.newBuilder()
            .setTimestamp(base + i * 1_000L)
            .putTags("host", GrpcValue.newBuilder().setStringValue("web1").build());
        for (int f = 0; f < SERIES_FIELDS; f++)
          point.putFields("f" + f, GrpcValue.newBuilder().setDoubleValue(i + f / 10.0).build());
        write.addPoints(point);
      }
      assertThat(blocking.timeSeriesWrite(write.build()).getWritten()).isEqualTo(chunk);
    }
  }

  /**
   * The client has its first batch and reads no more, so the server is blocked on the transport: the stream is listed, which is
   * checked before the cancel. After it the call must end CANCELLED, and the stream must leave the list and hold no slot of the
   * admission gate.
   */
  private void cancelAndAssertTheStreamIsGone(final StalledClient<?, ?> client, final int baseline) throws InterruptedException {
    assertThat(client.firstMessage.await(30, TimeUnit.SECONDS)).as("the stream answered a first batch").isTrue();
    assertThat(getServer(0).getRunningQueries().getRunning()).as("the stream is still running when the client cancels").hasSize(1);
    // A stream that waits for its client does no work: it holds no slot, which is what other requests would queue behind
    await().atMost(Duration.ofSeconds(10)).untilAsserted(
        () -> assertThat(gate.getRunning()).as("the waiting stream holds a slot of the admission gate").isEqualTo(baseline));

    client.cancel();

    assertThat(client.closed.await(30, TimeUnit.SECONDS)).as("the client saw its call end").isTrue();
    assertThat(client.terminal.getCode()).as("the call ended by the client's cancel, not by the server finishing or failing")
        .isEqualTo(Status.Code.CANCELLED);
    awaitNothingRunning(baseline, Duration.ofSeconds(10));
  }

  /**
   * The client has its first batch and reads no more, so the server is blocked on the transport with the stream listed. The
   * listed statement is then terminated and the client does NOT cancel: the call must end as terminated, and the stream must
   * leave the list, well before the write timeout of this fixture (120 s).
   */
  private void terminateAndAssertTheStreamIsGone(final StalledClient<?, ?> client, final int baseline) throws InterruptedException {
    assertThat(client.firstMessage.await(30, TimeUnit.SECONDS)).as("the stream answered a first batch").isTrue();
    final List<RunningQuery> running = getServer(0).getRunningQueries().getRunning();
    assertThat(running).as("the stream is still running when it is terminated").hasSize(1);
    await().atMost(Duration.ofSeconds(10)).untilAsserted(
        () -> assertThat(gate.getRunning()).as("the stream waits for its client, holding no slot").isEqualTo(baseline));

    assertThat(running.getFirst().terminate("root")).as("the stream had not been terminated before").isTrue();

    // Still without reading on: the server stops the stream on the terminate alone
    awaitNothingRunning(baseline, Duration.ofSeconds(10));
    assertThat(client.closed.getCount()).as("the client has not cancelled, and has not read the end of the call yet").isOne();

    // The client sees how the call ended only once it has read what the server sent before it: it reads on now
    client.readAll();
    assertThat(client.closed.await(30, TimeUnit.SECONDS)).as("the client saw its call end").isTrue();
    assertThat(client.terminal.getCode()).as("the call ended as terminated").isEqualTo(Status.Code.CANCELLED);
    assertThat(client.trailers.get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).as("the call ended as terminated")
        .isEqualTo(QueryTerminatedException.class.getName());
  }

  /** The work the client gave up on leaves the list of running statements and gives its slot of the admission gate back. */
  private void awaitNothingRunning(final int baseline, final Duration atMost) {
    await().atMost(atMost).untilAsserted(() -> {
      assertThat(getServer(0).getRunningQueries().getRunning())
          .as("the cancelled stream is still running on the server, holding its admission slot").isEmpty();
      assertThat(gate.getRunning()).as("the cancelled stream still holds its slot of the admission gate").isEqualTo(baseline);
    });
  }

  private GrpcTestAuthInterceptor authentication() {
    return new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName());
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  /**
   * Takes the first message and requests no other, so the server runs out of flow-control credit and waits for the transport,
   * until {@link #cancel()}. Keeps that message and the status the call ended with.
   */
  private static final class StalledClient<ReqT, RespT> implements ClientResponseObserver<ReqT, RespT> {
    private final CountDownLatch firstMessage = new CountDownLatch(1);
    private final CountDownLatch closed       = new CountDownLatch(1);

    private volatile RespT                          first;
    private volatile Status                         terminal;
    private volatile Metadata                       trailers;
    private volatile ClientCallStreamObserver<ReqT> call;

    @Override
    public void beforeStart(final ClientCallStreamObserver<ReqT> requestStream) {
      requestStream.disableAutoRequestWithInitial(1);
      call = requestStream;
    }

    @Override
    public void onNext(final RespT value) {
      if (first == null)
        first = value;
      firstMessage.countDown();
    }

    @Override
    public void onError(final Throwable t) {
      terminal = Status.fromThrowable(t);
      trailers = Status.trailersFromThrowable(t);
      closed.countDown();
    }

    @Override
    public void onCompleted() {
      terminal = Status.OK;
      closed.countDown();
    }

    void cancel() {
      call.cancel("the client is done", null);
    }

    /** Requests every message left, so the client reads the call to its end. */
    void readAll() {
      call.request(Integer.MAX_VALUE);
    }
  }
}
