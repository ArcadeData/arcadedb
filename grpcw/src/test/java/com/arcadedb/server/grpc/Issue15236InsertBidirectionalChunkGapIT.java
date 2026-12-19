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
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15236: the chunks of {@code InsertBidirectional} are numbered 1, 2, 3, ... and the session keeps a
 * watermark, a chunk at or below which is a replay, acknowledged with zero tallies and not applied. The watermark followed
 * whatever sequence was applied last, so a client that sent chunk 3 before chunk 2 had chunk 3 applied and the watermark moved
 * to 3, and chunk 2, arriving under a watermark it never reached, was acknowledged as a replay and its rows dropped, while the
 * session committed OK. A sequence that skips ahead of the next one due is now refused, as the {@code /ws} insert session does.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class Issue15236InsertBidirectionalChunkGapIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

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
    typeName = "Issue15236_" + System.nanoTime();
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

  /** The issue: 1, 3, then 2. Chunk 3 is refused, so no chunk the client was told about is ever dropped. */
  @ParameterizedTest
  @EnumSource(value = InsertOptions.TransactionMode.class, names = { "PER_STREAM", "PER_BATCH", "PER_ROW" })
  void aChunkThatSkipsAheadIsRefusedInEveryTransactionMode(final InsertOptions.TransactionMode mode) throws Exception {
    final BidiSession session = new BidiSession(mode);
    assertThat(session.sendChunk(1, 1).getInserted()).isEqualTo(1);

    session.send(chunk(3, 3));
    final Throwable refusal = session.nextTerminal();
    assertThat(Status.fromThrowable(refusal).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(Status.fromThrowable(refusal).getDescription()).contains("skips ahead").contains("expects 2");

    assertThat(storedRows(3)).as("the row of the refused chunk").isZero();
  }

  /** The first chunk is chunk 1: a session that starts at 2 has the same loss waiting for it. */
  @Test
  void theFirstChunkMustBeChunkOne() throws Exception {
    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_STREAM);

    session.send(chunk(2, 2));
    final Throwable refusal = session.nextTerminal();
    assertThat(Status.fromThrowable(refusal).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(Status.fromThrowable(refusal).getDescription()).contains("skips ahead").contains("expects 1");

    assertThat(storedRows(2)).isZero();
  }

  /** What the guard must leave alone: contiguous chunks and the replay of one already applied. */
  @Test
  void contiguousChunksAndAReplayAreStillAccepted() throws Exception {
    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_STREAM);

    assertThat(session.sendChunk(1, 1).getInserted()).isEqualTo(1);
    assertThat(session.sendChunk(2, 2).getInserted()).isEqualTo(1);

    final BatchAck replay = session.sendChunk(2, 2);
    assertThat(replay.getChunkSeq()).isEqualTo(2);
    assertThat(replay.getInserted()).as("a replay is acknowledged and not applied").isZero();
    assertThat(replay.getFailed()).isZero();

    assertThat(session.sendChunk(3, 3).getInserted()).isEqualTo(1);

    final InsertSummary summary = session.commit();
    assertThat(summary.getReceived()).isEqualTo(3);
    assertThat(summary.getInserted()).isEqualTo(3);
    assertThat(storedRows(1, 2, 3)).isEqualTo(3);
  }

  /**
   * A failed chunk is acknowledged as failed and the session goes on with the chunk after it (issue #12130), so the sequence
   * of a failed chunk counts as answered: the next one is accepted, one more past it is refused.
   */
  @Test
  void theChunkAfterAFailedChunkGoesOnButNotPastIt() throws Exception {
    sql("INSERT INTO " + typeName + " SET n = 1, existing = true");

    final BidiSession session = new BidiSession(InsertOptions.TransactionMode.PER_ROW);
    final BatchAck failed = session.sendChunk(1, 1);
    assertThat(failed.getFailed()).as("the row collides with the existing one").isEqualTo(1);
    assertThat(failed.getInserted()).isZero();

    final BatchAck after = session.sendChunk(2, 2);
    assertThat(after.getErrorsList()).as("the chunk after the failed one").isEmpty();
    assertThat(after.getInserted()).isEqualTo(1);

    session.send(chunk(4, 4));
    final Throwable refusal = session.nextTerminal();
    assertThat(Status.fromThrowable(refusal).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(Status.fromThrowable(refusal).getDescription()).contains("skips ahead").contains("expects 3");

    assertThat(storedRows(2)).isEqualTo(1);
    assertThat(storedRows(4)).isZero();
  }

  /** A chunk of one row {@code n = row}, numbered {@code seq}. */
  private InsertChunk chunk(final long seq, final int row) {
    return InsertChunk.newBuilder().setChunkSeq(seq)
        .addRows(GrpcRecord.newBuilder().setType(typeName).putProperties("n", GrpcValue.newBuilder().setInt64Value(row).build()))
        .build();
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

    BidiSession(final InsertOptions.TransactionMode mode) throws InterruptedException {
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
          .setTargetClass(typeName).setConflictMode(InsertOptions.ConflictMode.CONFLICT_ERROR).setTransactionMode(mode).build();
      req.onNext(InsertRequest.newBuilder().setStart(Start.newBuilder().setDatabase(getDatabaseName()).setOptions(options)).build());
      final Object started = next("Started");
      assertThat(started).as("Started").isInstanceOf(InsertResponse.class);
      sessionId = ((InsertResponse) started).getStarted().getSessionId();
    }

    void send(final InsertChunk chunk) {
      req.onNext(InsertRequest.newBuilder().setChunk(chunk.toBuilder().setSessionId(sessionId)).build());
    }

    /** Sends the chunk numbered {@code seq} with the row {@code n = row} and returns its acknowledgement. */
    BatchAck sendChunk(final long seq, final int row) throws InterruptedException {
      send(chunk(seq, row));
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

    /** The error that ended the call: whatever else the session answers first is not the refusal this waits for. */
    Throwable nextTerminal() throws InterruptedException {
      final Object event = next("the end of the call");
      assertThat(event).as("the call must end with an error, got the answer: %s", event).isInstanceOf(Throwable.class);
      return (Throwable) event;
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
