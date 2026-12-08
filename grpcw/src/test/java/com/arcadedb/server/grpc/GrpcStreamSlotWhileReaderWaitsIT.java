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
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.server.ServerPlugin;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToIntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A server-streaming call that waits for its client to read on holds no slot of the query admission gate: the slot covers the
 * work of producing a batch, not the time the client takes to read it, and a stream that goes on takes a slot again for the next
 * batch.
 * <p>
 * The gate has ONE slot and no queue in every case, so another request is served only when the stream holds nothing. Each stream
 * is far larger than what a transport takes without its reader (its flow-control window grows to 8 MiB at most), and its
 * client reads the first batch and nothing more, so the server is blocked on the transport.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class GrpcStreamSlotWhileReaderWaitsIT extends BaseGrpcServerTest {
  private static final String DOCUMENT_TYPE   = "Many";
  private static final String UNCOMMITTED_PAD = "only the transaction has this row";
  private static final String SERIES          = "Samples";
  private static final int    ROWS            = 20_000;
  private static final int    PAD_LENGTH      = 1_000;
  private static final int    SERIES_FIELDS   = 64;

  private final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub         stub;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub blocking;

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
    blocking = ArcadeDbServiceGrpc.newBlockingStub(channel).withInterceptors(authentication());

    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    try {
      if (channel != null) {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
      }
    } finally {
      GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
      GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
      GlobalConfiguration.SERVER_GRPC_STREAM_WRITE_TIMEOUT_MS.reset();
    }
  }

  @Test
  void aStreamQueryWaitingForItsReaderHoldsNoSlot() throws Exception {
    final int baseline = gate.getRunning();
    final ReadingClient<StreamQueryRequest, QueryResult> client = new ReadingClient<>(QueryResult::getRecordsCount);
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, StreamQueryRequest.RetrievalMode.CURSOR, null), client);

    assertWaitsWithoutASlot(client, baseline);
    assertReadsOnToTheEnd(client, ROWS, baseline);
  }

  @Test
  void aMaterializedStreamQueryWaitingForItsReaderHoldsNoSlot() throws Exception {
    final int baseline = gate.getRunning();
    final ReadingClient<StreamQueryRequest, QueryResult> client = new ReadingClient<>(QueryResult::getRecordsCount);
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, StreamQueryRequest.RetrievalMode.MATERIALIZE_ALL, null), client);

    assertWaitsWithoutASlot(client, baseline);
    assertReadsOnToTheEnd(client, ROWS, baseline);
  }

  /**
   * Inside a client-managed transaction the stream runs on the transaction's own thread, not on the gRPC thread that was
   * admitted: the slot the call took goes back from there, and the batches that follow are admitted from there. The row only
   * the transaction has proves the stream read inside it.
   */
  @Test
  void aStreamQueryInsideATransactionWaitingForItsReaderHoldsNoSlot() throws Exception {
    final TransactionContext transaction = TransactionContext.newBuilder()
        .setTransactionId(blocking.beginTransaction(
            BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build()).getTransactionId())
        .setDatabase(getDatabaseName())
        .build();
    final ReadingClient<StreamQueryRequest, QueryResult> client = new ReadingClient<>(QueryResult::getRecordsCount);
    try {
      blocking.executeCommand(ExecuteCommandRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setTransaction(transaction)
          .setCommand("INSERT INTO " + DOCUMENT_TYPE + " SET i = -1, pad = '" + UNCOMMITTED_PAD + "'")
          .build());

      final int baseline = gate.getRunning();
      stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE + " ORDER BY i", StreamQueryRequest.RetrievalMode.CURSOR, transaction),
          client);

      assertWaitsWithoutASlot(client, baseline);
      assertReadsOnToTheEnd(client, ROWS + 1, baseline);
      assertThat(client.first.getRecords(0).getPropertiesMap().get("pad").getStringValue())
          .as("the first batch holds the row only the transaction has: the stream read inside the transaction")
          .isEqualTo(UNCOMMITTED_PAD);
    } catch (final Throwable failure) {
      // A stream that did not stop still holds the transaction's thread and the rollback queues behind it: the stream is
      // cancelled first, the rollback is bounded, and its own failure never replaces the one the test reports
      client.cancel();
      try {
        rollback(transaction);
      } catch (final RuntimeException e) {
        failure.addSuppressed(e);
      }
      throw failure;
    }
    rollback(transaction);
  }

  @Test
  void aTimeSeriesQueryWaitingForItsReaderHoldsNoSlot() throws Exception {
    createSeries();

    final int baseline = gate.getRunning();
    final ReadingClient<TimeSeriesQueryRequest, TimeSeriesQueryResult> client = new ReadingClient<>(TimeSeriesQueryResult::getRowsCount);
    stub.timeSeriesQuery(timeSeriesQuery().build(), client);

    assertWaitsWithoutASlot(client, baseline);
    assertReadsOnToTheEnd(client, ROWS, baseline);
  }

  @Test
  void anAggregatedTimeSeriesQueryWaitingForItsReaderHoldsNoSlot() throws Exception {
    createSeries();

    final TimeSeriesAggregation.Builder aggregation = TimeSeriesAggregation.newBuilder().setBucketIntervalMs(1_000L);
    for (int f = 0; f < SERIES_FIELDS; f++)
      for (final TimeSeriesAggregationType type : new TimeSeriesAggregationType[] { TimeSeriesAggregationType.TS_AGG_AVG,
          TimeSeriesAggregationType.TS_AGG_MAX })
        aggregation.addRequests(TimeSeriesAggregationRequest.newBuilder().setField("f" + f).setType(type));

    final int baseline = gate.getRunning();
    final ReadingClient<TimeSeriesQueryRequest, TimeSeriesQueryResult> client = new ReadingClient<>(TimeSeriesQueryResult::getBucketsCount);
    stub.timeSeriesQuery(timeSeriesQuery().setAggregation(aggregation).build(), client);

    assertWaitsWithoutASlot(client, baseline);
    assertReadsOnToTheEnd(client, ROWS, baseline);
  }

  /**
   * A stream that goes on needs a slot again for the next batch. When none is free and none can be waited for, the call ends
   * with the status every other refused request gets, and leaves nothing behind.
   */
  @Test
  void aStreamQueryThatFindsNoSlotForItsNextBatchEndsAborted() throws Exception {
    final int baseline = gate.getRunning();
    final ReadingClient<StreamQueryRequest, QueryResult> client = new ReadingClient<>(QueryResult::getRecordsCount);
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, StreamQueryRequest.RetrievalMode.CURSOR, null), client);

    assertEndsAbortedWhenNoSlotIsFree(client, baseline);
  }

  @Test
  void aTimeSeriesQueryThatFindsNoSlotForItsNextBatchEndsAborted() throws Exception {
    createSeries();

    final int baseline = gate.getRunning();
    final ReadingClient<TimeSeriesQueryRequest, TimeSeriesQueryResult> client = new ReadingClient<>(TimeSeriesQueryResult::getRowsCount);
    stub.timeSeriesQuery(timeSeriesQuery().build(), client);

    assertEndsAbortedWhenNoSlotIsFree(client, baseline);
  }

  private void assertEndsAbortedWhenNoSlotIsFree(final ReadingClient<?, ?> client, final int baseline) throws InterruptedException {
    assertWaitsWithoutASlot(client, baseline);

    try (final QueryAdmissionGate.Ticket ignored = gate.admit(0)) {
      client.resume();

      assertThat(client.closed.await(30, TimeUnit.SECONDS)).as("the client saw its call end").isTrue();
      assertThat(client.terminal.getCode()).as("the call was refused the slot of its next batch").isEqualTo(Status.Code.ABORTED);
      assertThat(client.rows.get()).as("the stream stopped before its end").isLessThan(ROWS);
    }

    await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
      assertThat(getServer(0).getRunningQueries().getRunning()).as("the refused stream is still listed").isEmpty();
      assertThat(gate.getRunning()).as("the refused stream left a slot behind").isEqualTo(baseline);
    });
  }

  /**
   * The client cancels while its stream waits in the queue for the slot of its next batch: the stream leaves the queue at once,
   * where it used to wait for the slot or for the queue's timeout, whichever came first, with its thread and its result set.
   * The timeout is far longer than the test, so a stream that stayed would fail it.
   */
  @Test
  void aStreamQueryWhoseClientCancelsWhileItWaitsForASlotLeavesTheQueue() throws Exception {
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(600_000L);
    final int baseline = gate.getRunning();
    final ReadingClient<StreamQueryRequest, QueryResult> client = new ReadingClient<>(QueryResult::getRecordsCount);
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, StreamQueryRequest.RetrievalMode.CURSOR, null), client);
    assertWaitsWithoutASlot(client, baseline);

    try (final QueryAdmissionGate.Ticket ignored = gate.admit(0)) {
      client.resume();
      await().atMost(Duration.ofSeconds(30)).until(() -> gate.getQueued() == 1);

      client.cancel();

      await().atMost(Duration.ofSeconds(10)).untilAsserted(
          () -> assertThat(gate.getQueued()).as("the cancelled stream still waits for a slot").isZero());
      assertThat(client.closed.await(30, TimeUnit.SECONDS)).as("the client saw its call end").isTrue();
      assertThat(client.terminal.getCode()).isEqualTo(Status.Code.CANCELLED);
    }

    await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
      assertThat(getServer(0).getRunningQueries().getRunning()).as("the cancelled stream is still listed").isEmpty();
      assertThat(gate.getRunning()).as("the cancelled stream left a slot behind").isEqualTo(baseline);
    });
  }

  /**
   * A statement terminated by an administrator while its stream waits in the queue for the slot of its next batch leaves the
   * queue at once and ends as a terminated statement does.
   */
  @Test
  void aStreamQueryTerminatedWhileItWaitsForASlotLeavesTheQueue() throws Exception {
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(600_000L);
    final int baseline = gate.getRunning();
    final ReadingClient<StreamQueryRequest, QueryResult> client = new ReadingClient<>(QueryResult::getRecordsCount);
    stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE, StreamQueryRequest.RetrievalMode.CURSOR, null), client);
    assertWaitsWithoutASlot(client, baseline);

    try (final QueryAdmissionGate.Ticket ignored = gate.admit(0)) {
      client.resume();
      await().atMost(Duration.ofSeconds(30)).until(() -> gate.getQueued() == 1);

      assertThat(getServer(0).getRunningQueries().getRunning()).hasSize(1);
      getServer(0).getRunningQueries().getRunning().iterator().next().terminate("an administrator");

      await().atMost(Duration.ofSeconds(10)).untilAsserted(
          () -> assertThat(gate.getQueued()).as("the terminated stream still waits for a slot").isZero());
      assertThat(client.closed.await(30, TimeUnit.SECONDS)).as("the client saw its call end").isTrue();
      assertThat(client.terminal.getCode()).isEqualTo(Status.Code.CANCELLED);
    }

    await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
      assertThat(getServer(0).getRunningQueries().getRunning()).as("the terminated stream is still listed").isEmpty();
      assertThat(gate.getRunning()).as("the terminated stream left a slot behind").isEqualTo(baseline);
    });
  }

  /**
   * A commit of the transaction the stream runs in takes the slot the stream gave back, and waits for the stream on the
   * transaction's thread. The stream, once its client reads on, has to take a slot for its next batch: it must not queue for the
   * one the commit holds, or the two wait for each other until the queue gives up. It ends ABORTED at once, and what the
   * transaction holds is committed all the same.
   */
  @Test
  void aStreamQueryInsideATransactionDoesNotQueueForTheSlotOfACommitWaitingBehindIt() throws Exception {
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(120_000L);
    final TransactionContext transaction = TransactionContext.newBuilder()
        .setTransactionId(blocking.beginTransaction(
            BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build()).getTransactionId())
        .setDatabase(getDatabaseName())
        .build();
    final ReadingClient<StreamQueryRequest, QueryResult> client = new ReadingClient<>(QueryResult::getRecordsCount);
    final CountDownLatch committed = new CountDownLatch(1);
    final AtomicReference<CommitTransactionResponse> commit = new AtomicReference<>();
    try {
      blocking.executeCommand(ExecuteCommandRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setTransaction(transaction)
          .setCommand("INSERT INTO " + DOCUMENT_TYPE + " SET i = -1, pad = '" + UNCOMMITTED_PAD + "'")
          .build());

      final int baseline = gate.getRunning();
      stub.streamQuery(streamQuery("SELECT FROM " + DOCUMENT_TYPE + " ORDER BY i", StreamQueryRequest.RetrievalMode.CURSOR, transaction),
          client);
      assertWaitsWithoutASlot(client, baseline);

      final ArcadeDbGrpcService.TransactionContext running = service().getActiveTransactionForTesting(transaction.getTransactionId());
      stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(transaction).build(),
          new StreamObserver<>() {
            @Override
            public void onNext(final CommitTransactionResponse value) {
              commit.set(value);
            }

            @Override
            public void onError(final Throwable t) {
              committed.countDown();
            }

            @Override
            public void onCompleted() {
              committed.countDown();
            }
          });
      await().atMost(Duration.ofSeconds(30)).until(() -> running.executor.getQueue().size() == 1);
      assertThat(gate.getRunning()).as("the commit holds the only slot while it waits for the stream").isEqualTo(baseline + 1);

      client.resume();

      assertThat(client.closed.await(30, TimeUnit.SECONDS)).as("the stream ended instead of queueing for the slot").isTrue();
      assertThat(client.terminal.getCode()).isEqualTo(Status.Code.ABORTED);
      assertThat(committed.await(30, TimeUnit.SECONDS)).as("the commit ran once the stream was gone").isTrue();
      assertThat(commit.get()).isNotNull();
      assertThat(commit.get().getCommitted()).as("the transaction was not ended with the stream").isTrue();
      assertThat(getServerDatabase(0, getDatabaseName()).countType(DOCUMENT_TYPE, false)).as("the row only the transaction had")
          .isEqualTo(ROWS + 1);
      await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(gate.getRunning()).isEqualTo(baseline));
    } catch (final Throwable failure) {
      client.cancel();
      try {
        rollback(transaction);
      } catch (final RuntimeException e) {
        failure.addSuppressed(e);
      }
      throw failure;
    }
  }

  /** The stream is blocked on the transport: it is listed, holds no slot, and the one slot of the gate serves another client. */
  private void assertWaitsWithoutASlot(final ReadingClient<?, ?> client, final int baseline) throws InterruptedException {
    assertThat(client.firstMessage.await(30, TimeUnit.SECONDS)).as("the stream answered a first batch").isTrue();
    // The server writes what the transport takes and then waits for the client: from there on it holds no slot, for as long as
    // the client reads nothing
    await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(20)).untilAsserted(
        () -> assertThat(gate.getRunning()).as("a stream waiting for its client holds a slot of the admission gate")
            .isEqualTo(baseline));
    assertThat(getServer(0).getRunningQueries().getRunning()).as("the stream is still running, and listed").hasSize(1);

    // The only slot of the gate is free for it
    assertThat(blocking.executeQuery(ExecuteQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setQuery("SELECT 1 AS one")
        .build()).getResultsList()).isNotEmpty();
    assertThat(gate.getRunning()).isEqualTo(baseline);
  }

  /** The client reads on: the stream goes on, batch after batch, and ends complete with its slot given back. */
  private void assertReadsOnToTheEnd(final ReadingClient<?, ?> client, final int expectedRows, final int baseline)
      throws InterruptedException {
    client.resume();

    assertThat(client.closed.await(60, TimeUnit.SECONDS)).as("the client saw its call end").isTrue();
    assertThat(client.terminal.getCode()).as("the stream ended complete").isEqualTo(Status.Code.OK);
    assertThat(client.rows.get()).as("every row reached the client").isEqualTo(expectedRows);
    await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
      assertThat(getServer(0).getRunningQueries().getRunning()).as("the finished stream is still listed").isEmpty();
      assertThat(gate.getRunning()).as("the finished stream still holds a slot").isEqualTo(baseline);
    });
  }

  private StreamQueryRequest streamQuery(final String query, final StreamQueryRequest.RetrievalMode mode,
      final TransactionContext transaction) {
    final StreamQueryRequest.Builder request = StreamQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setQuery(query)
        .setRetrievalMode(mode)
        .setBatchSize(10);
    if (transaction != null)
      request.setTransaction(transaction);
    return request.build();
  }

  private TimeSeriesQueryRequest.Builder timeSeriesQuery() {
    return TimeSeriesQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setType(SERIES)
        .setBatchSize(10);
  }

  private void rollback(final TransactionContext transaction) {
    blocking.withDeadlineAfter(10, TimeUnit.SECONDS).rollbackTransaction(
        RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(transaction).build());
  }

  /** A series of {@code ROWS} points of {@code SERIES_FIELDS} double fields, a stream of many MB, written in chunks. */
  private void createSeries() {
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

  private ArcadeDbGrpcService service() {
    for (final ServerPlugin plugin : getServer(0).getPlugins())
      if (plugin instanceof GrpcServerPlugin grpc)
        return grpc.getService();
    throw new IllegalStateException("The gRPC plugin is not running");
  }

  private GrpcTestAuthInterceptor authentication() {
    return new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName());
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  /**
   * Takes the first message and requests no other, so the server runs out of flow-control credit and waits for the transport,
   * until {@link #resume()}. Counts the rows it is given, and keeps the first message and the status the call ended with.
   */
  private static final class ReadingClient<ReqT, RespT> implements ClientResponseObserver<ReqT, RespT> {
    private final CountDownLatch      firstMessage = new CountDownLatch(1);
    private final CountDownLatch      closed       = new CountDownLatch(1);
    private final AtomicInteger       rows         = new AtomicInteger();
    private final ToIntFunction<RespT> rowsOf;

    private volatile RespT                          first;
    private volatile Status                         terminal;
    private volatile ClientCallStreamObserver<ReqT> call;

    private ReadingClient(final ToIntFunction<RespT> rowsOf) {
      this.rowsOf = rowsOf;
    }

    @Override
    public void beforeStart(final ClientCallStreamObserver<ReqT> requestStream) {
      requestStream.disableAutoRequestWithInitial(1);
      call = requestStream;
    }

    @Override
    public void onNext(final RespT value) {
      if (first == null)
        first = value;
      rows.addAndGet(rowsOf.applyAsInt(value));
      firstMessage.countDown();
    }

    @Override
    public void onError(final Throwable t) {
      terminal = Status.fromThrowable(t);
      closed.countDown();
    }

    @Override
    public void onCompleted() {
      terminal = Status.OK;
      closed.countDown();
    }

    void resume() {
      call.request(Integer.MAX_VALUE);
    }

    void cancel() {
      final ClientCallStreamObserver<ReqT> started = call;
      if (started != null)
        started.cancel("the client is done", null);
    }
  }
}
