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
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15386: a chunk of {@code InsertBidirectional} that failed was acknowledged as failed and the session
 * went on with the chunk after it (issue #12130), but the replay watermark stayed below the failed chunk. Once the next chunk
 * moved the watermark past it, a replay of the failed chunk landed at or below the watermark and was acknowledged as a replay
 * with every count 0, no error, its rows never applied, while the {@code COMMIT} answered OK: the end state of issue #15236,
 * reached through the route that fix left open. The same watermark invited a replay of a partly committed chunk to apply the
 * rows that had committed a second time (issue #12576).
 * <p>
 * A failed chunk now spends its sequence: the watermark moves to it, so the chunk after it is the next due as on the {@code /ws}
 * insert session, and a replay of it is answered as a failure that applied nothing, which tells the client to resend the rows
 * its acknowledgement lists as failed under a new sequence. A replay of a chunk that was applied is still a zero-count replay.
 * <p>
 * Issue #15520: the same holds for the earlier chunks of a {@code PER_BATCH} batch that a later chunk's failed commit rolled back.
 * They were acknowledged as applied, but their rows went with the batch, so their replays are answered as failed too.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class Issue15386InsertBidirectionalFailedChunkReplayIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  private static final String CHUNK_ALREADY_FAILED = "CHUNK_ALREADY_FAILED";

  private ManagedChannel                          channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub asyncStub;
  private String                                  typeName;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    asyncStub = ArcadeDbServiceGrpc.newStub(ClientInterceptors.intercept(channel, new AuthClientInterceptor()));
    typeName = "Issue15386_" + System.nanoTime();
    sql("CREATE DOCUMENT TYPE " + typeName);
    sql("CREATE PROPERTY " + typeName + ".n INTEGER");
    sql("CREATE INDEX ON " + typeName + "(n) UNIQUE");
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    sql("DROP TYPE " + typeName + " IF EXISTS UNSAFE");
    if (channel != null) {
      // shutdownNow: a call a failed assertion left open would otherwise hold the server's shutdown until its grace period
      channel.shutdownNow();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  /**
   * The issue: {@code PER_BATCH} with a batch of 3 rows, one row per chunk. Another writer takes {@code n = 2} between chunks 2
   * and 3, so the commit of the batch inside chunk 3 is refused as a whole. Chunk 4 goes on, then chunk 3 is replayed: it must not
   * be answered like a chunk that was applied, and the call still ends with the rows that were applied.
   */
  @Test
  void aReplayOfAChunkThatFailedAsAWholeIsNotAcknowledgedAsApplied() throws Exception {
    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_BATCH, 3);
    assertThat(session.sendChunk(1, 1).getInserted()).isEqualTo(1);
    assertThat(session.sendChunk(2, 2).getInserted()).isEqualTo(1);

    sql("INSERT INTO " + typeName + " SET n = 2, existing = true");

    final BatchAck failed = session.sendChunk(3, 3);
    assertThat(failed.getFailed()).as("the rolled-back batch 1..3").isEqualTo(3);
    assertThat(failed.getInserted()).isZero();

    assertThat(session.sendChunk(4, 4).getInserted()).as("the chunk after the failed one").isEqualTo(1);

    final BatchAck replay = session.sendChunk(3, 3);
    assertThat(replay.getChunkSeq()).isEqualTo(3);
    assertThat(replay.getInserted()).as("the replay is not applied").isZero();
    assertThat(replay.getFailed()).as("and says so: never a zero-count success").isEqualTo(1);
    assertThat(replay.getErrorsList()).hasSize(1);
    assertThat(replay.getErrors(0).getCode()).isEqualTo(CHUNK_ALREADY_FAILED);

    assertThat(session.sendChunk(5, 5).getInserted()).isEqualTo(1);

    final InsertSummary summary = session.commit();
    assertThat(summary.getReceived()).as("the replay does not count its rows a second time").isEqualTo(5);
    assertThat(summary.getInserted()).isEqualTo(2);
    assertThat(summary.getFailed()).isEqualTo(3);
    assertThat(storedRows(1, 2, 3, 4, 5)).as("the rows of the chunks 4 and 5").isEqualTo(2);
  }

  /**
   * Issue #15520: the commit that fails inside chunk 3 also takes the rows of chunks 1 and 2 with it, which belong to the same
   * {@code PER_BATCH} batch and were acknowledged as inserted at the time. Their replays must be answered as failed like the one of
   * chunk 3, not as replays of applied chunks, and must not count their rows a second time.
   */
  @Test
  void aReplayOfAnEarlierChunkOfABatchThatALaterChunkLostIsAnsweredAsFailed() throws Exception {
    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_BATCH, 3);
    assertThat(session.sendChunk(1, 1).getInserted()).isEqualTo(1);
    assertThat(session.sendChunk(2, 2).getInserted()).isEqualTo(1);

    sql("INSERT INTO " + typeName + " SET n = 2, existing = true");

    final BatchAck failed = session.sendChunk(3, 3);
    assertThat(failed.getFailed()).as("the rolled-back batch 1..3").isEqualTo(3);

    for (final int seq : new int[] { 1, 2, 3 }) {
      final BatchAck replay = session.sendChunk(seq, seq);
      assertThat(replay.getChunkSeq()).isEqualTo(seq);
      assertThat(replay.getInserted()).as("the replay of chunk %s is not applied", seq).isZero();
      assertThat(replay.getFailed()).as("and says so: its row was lost with the batch").isEqualTo(1);
      assertThat(replay.getErrorsList()).hasSize(1);
      assertThat(replay.getErrors(0).getCode()).isEqualTo(CHUNK_ALREADY_FAILED);
    }

    final InsertSummary summary = session.commit();
    assertThat(summary.getReceived()).as("the replays do not count their rows a second time").isEqualTo(3);
    assertThat(summary.getInserted()).isZero();
    assertThat(summary.getFailed()).isEqualTo(3);
    assertThat(storedRows(1, 2, 3)).isZero();
  }

  /**
   * Only the chunks with a row in the lost transaction are answered as failed. With a batch of 3 and two rows per chunk the
   * batch commits after {@code n = 3}, in the middle of chunk 2: chunk 1 is stored whole and its replay stays a zero-count replay,
   * chunk 2 lost {@code n = 4} with the batch that chunk 3 failed to commit, and its replay is answered as failed. A chunk that
   * wrote nothing into the lost batch (here an empty one) is not either.
   */
  @Test
  void onlyTheChunksWithARowInTheLostBatchAreAnsweredAsFailedOnReplay() throws Exception {
    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_BATCH, 3);
    assertThat(session.sendChunk(1, 1, 2).getInserted()).isEqualTo(2);
    assertThat(session.sendChunk(2, 3, 4).getInserted()).isEqualTo(2);
    assertThat(session.sendChunk(3).getInserted()).as("an empty chunk").isZero();

    sql("INSERT INTO " + typeName + " SET n = 6, existing = true");

    final BatchAck failed = session.sendChunk(4, 5, 6);
    assertThat(failed.getFailed()).as("n = 4, 5 and 6 of the rolled-back batch").isEqualTo(3);

    final BatchAck replayOfStored = session.sendChunk(1, 1, 2);
    assertThat(replayOfStored.getFailed()).as("chunk 1 committed with the first batch").isZero();
    assertThat(replayOfStored.getErrorsList()).isEmpty();

    final BatchAck replayOfEmpty = session.sendChunk(3);
    assertThat(replayOfEmpty.getFailed()).as("the empty chunk lost nothing").isZero();
    assertThat(replayOfEmpty.getErrorsList()).isEmpty();

    final BatchAck replayOfStraddling = session.sendChunk(2, 3, 4);
    assertThat(replayOfStraddling.getInserted()).isZero();
    assertThat(replayOfStraddling.getFailed()).as("n = 4 went with the lost batch").isEqualTo(2);
    assertThat(replayOfStraddling.getErrors(0).getCode()).isEqualTo(CHUNK_ALREADY_FAILED);

    assertThat(session.sendChunk(5, 4).getInserted()).as("n = 4 resent under a new sequence").isEqualTo(1);

    final InsertSummary summary = session.commit();
    assertThat(summary.getReceived()).isEqualTo(7);
    assertThat(summary.getInserted()).isEqualTo(4);
    assertThat(summary.getFailed()).isEqualTo(3);
    assertThat(storedRows(1, 2, 3, 4, 5, 6)).as("n = 1, 2, 3 and the resent 4").isEqualTo(4);
  }

  /**
   * Issue #12576: under {@code PER_ROW} a chunk that fails part way has committed the rows before the failure. The replay of that
   * chunk must not apply them again, and is answered as not applied.
   */
  @Test
  void aReplayOfAChunkThatFailedPartlyDoesNotApplyItsCommittedRowsAgain() throws Exception {
    sql("INSERT INTO " + typeName + " SET n = 2, existing = true");

    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_ROW, 0);
    final BatchAck failed = session.sendChunk(1, 1, 2, 3);
    assertThat(failed.getInserted()).as("n = 1 committed before n = 2 collided").isEqualTo(1);
    assertThat(failed.getFailed()).as("n = 2 and n = 3, which was never reached").isEqualTo(2);

    final BatchAck replay = session.sendChunk(1, 1, 2, 3);
    assertThat(replay.getInserted()).isZero();
    assertThat(replay.getUpdated()).isZero();
    assertThat(replay.getFailed()).as("the 3 rows of the replay, none applied").isEqualTo(3);
    assertThat(replay.getErrorsList()).hasSize(1);
    assertThat(replay.getErrors(0).getCode()).isEqualTo(CHUNK_ALREADY_FAILED);

    final InsertSummary summary = session.commit();
    assertThat(summary.getReceived()).isEqualTo(3);
    assertThat(summary.getInserted()).isEqualTo(1);
    assertThat(summary.getFailed()).isEqualTo(2);
    assertThat(storedRows(1, 2, 3)).as("n = 1, once").isEqualTo(1);
  }

  /**
   * A chunk can also come back normally with a failed row: the second {@code n = 1} collides at save, the chunk is applied with
   * {@code failed = 1} and nothing is thrown. It was answered as failed in part all the same, so its replay is not a zero-count
   * success either: the client is told to resend the rows its acknowledgement listed as failed under a new sequence.
   */
  @Test
  void aReplayOfAChunkThatReturnedWithAFailedRowIsAnsweredAsFailedToo() throws Exception {
    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_BATCH, 10);
    final BatchAck partly = session.sendChunk(1, 1, 1);
    assertThat(partly.getInserted()).as("the first n = 1 is stored").isEqualTo(1);
    assertThat(partly.getFailed()).as("the second n = 1 collides at save, and the chunk is applied").isEqualTo(1);

    final BatchAck replay = session.sendChunk(1, 1, 1);
    assertThat(replay.getInserted()).isZero();
    assertThat(replay.getFailed()).as("the 2 rows of the replay, none applied").isEqualTo(2);
    assertThat(replay.getErrorsList()).hasSize(1);
    assertThat(replay.getErrors(0).getCode()).isEqualTo(CHUNK_ALREADY_FAILED);

    final InsertSummary summary = session.commit();
    assertThat(summary.getReceived()).as("the replay does not count its rows a second time").isEqualTo(2);
    assertThat(summary.getInserted()).isEqualTo(1);
    assertThat(summary.getFailed()).isEqualTo(1);
    assertThat(storedRows(1)).isEqualTo(1);
  }

  /** What must stay as it was: the replay of a chunk that was applied is a zero-count replay, whether a failed chunk came after it or not. */
  @Test
  void aReplayOfAnAppliedChunkIsStillAZeroCountReplay() throws Exception {
    sql("INSERT INTO " + typeName + " SET n = 2, existing = true");

    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_ROW, 0);
    assertThat(session.sendChunk(1, 1).getInserted()).isEqualTo(1);
    assertThat(session.sendChunk(2, 2).getFailed()).as("n = 2 collides with the existing row").isEqualTo(1);

    final BatchAck replayOfApplied = session.sendChunk(1, 1);
    assertThat(replayOfApplied.getChunkSeq()).isEqualTo(1);
    assertThat(replayOfApplied.getInserted()).isZero();
    assertThat(replayOfApplied.getFailed()).isZero();
    assertThat(replayOfApplied.getErrorsList()).isEmpty();

    final BatchAck replayOfFailed = session.sendChunk(2, 2);
    assertThat(replayOfFailed.getFailed()).isEqualTo(1);
    assertThat(replayOfFailed.getErrors(0).getCode()).isEqualTo(CHUNK_ALREADY_FAILED);

    assertThat(session.sendChunk(3, 3).getInserted()).as("the session goes on").isEqualTo(1);
    final InsertSummary summary = session.commit();
    assertThat(summary.getReceived()).isEqualTo(3);
    assertThat(summary.getInserted()).isEqualTo(2);
    assertThat(summary.getFailed()).isEqualTo(1);
  }

  /** The rows of the test whose {@code n} is one of {@code values}, the pre-existing row left out. */
  private long storedRows(final int... values) {
    final StringBuilder in = new StringBuilder();
    for (final int value : values)
      in.append(in.length() == 0 ? "" : ", ").append(value);
    return getServer(0).getDatabaseForOperator(getDatabaseName())
        .query("sql", "SELECT count(*) AS total FROM " + typeName + " WHERE existing IS NULL AND n IN [" + in + "]").next()
        .<Long>getProperty("total");
  }

  private void sql(final String command) {
    getServer(0).getDatabaseForOperator(getDatabaseName()).command("sql", command);
  }

  /** One {@code InsertBidirectional} call: every message waits for the answer to the previous one. */
  private class BidiSession {
    private final BlockingQueue<Object>         events = new LinkedBlockingQueue<>();
    private final StreamObserver<InsertRequest> req;
    private final String                        sessionId;

    BidiSession(final InsertOptions.TransactionMode mode, final int serverBatchSize) throws InterruptedException {
      req = asyncStub.insertBidirectional(new StreamObserver<>() {
        @Override
        public void onNext(final InsertResponse value) {
          events.add(value);
        }

        @Override
        public void onError(final Throwable t) {
          events.add(t);
        }

        @Override
        public void onCompleted() {
        }
      });
      final InsertOptions options = InsertOptions.newBuilder().setDatabase(getDatabaseName())
          .setCredentials(DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build())
          .setTargetClass(typeName).setConflictMode(InsertOptions.ConflictMode.CONFLICT_ERROR).setTransactionMode(mode)
          .setServerBatchSize(serverBatchSize).build();
      req.onNext(InsertRequest.newBuilder().setStart(Start.newBuilder().setDatabase(getDatabaseName()).setOptions(options)).build());
      final Object started = next("Started");
      assertThat(started).as("Started").isInstanceOf(InsertResponse.class);
      sessionId = ((InsertResponse) started).getStarted().getSessionId();
    }

    /** Sends the chunk numbered {@code seq} with the rows {@code n = rows} and returns its acknowledgement. */
    BatchAck sendChunk(final long seq, final int... rows) throws InterruptedException {
      final InsertChunk.Builder chunk = InsertChunk.newBuilder().setSessionId(sessionId).setChunkSeq(seq);
      for (final int row : rows)
        chunk.addRows(GrpcRecord.newBuilder().setType(typeName).putProperties("n", GrpcValue.newBuilder().setInt64Value(row).build()));
      req.onNext(InsertRequest.newBuilder().setChunk(chunk).build());
      final Object event = next("BatchAck " + seq);
      assertThat(event).as("the answer to chunk %s", seq).isInstanceOf(InsertResponse.class);
      assertThat(((InsertResponse) event).hasBatchAck()).as("BatchAck, got: %s", event).isTrue();
      return ((InsertResponse) event).getBatchAck();
    }

    InsertSummary commit() throws InterruptedException {
      req.onNext(InsertRequest.newBuilder().setCommit(Commit.newBuilder().setSessionId(sessionId).build()).build());
      final Object event = next("Committed");
      assertThat(event).as("Committed").isInstanceOf(InsertResponse.class);
      assertThat(((InsertResponse) event).hasCommitted()).as("Committed, got: %s", event).isTrue();
      req.onCompleted();
      return ((InsertResponse) event).getCommitted().getSummary();
    }

    private Object next(final String what) throws InterruptedException {
      final Object event = events.poll(10, TimeUnit.SECONDS);
      assertThat(event).as(what).isNotNull();
      return event;
    }
  }

  private class AuthClientInterceptor implements ClientInterceptor {
    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(final MethodDescriptor<ReqT, RespT> method,
        final CallOptions callOptions, final Channel next) {
      return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
        @Override
        public void start(final Listener<RespT> responseListener, final Metadata headers) {
          headers.put(USER_HEADER, "root");
          headers.put(PASSWORD_HEADER, DEFAULT_PASSWORD_FOR_TESTS);
          headers.put(DATABASE_HEADER, getDatabaseName());
          super.start(responseListener, headers);
        }
      };
    }
  }
}
