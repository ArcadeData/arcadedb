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

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13240: a {@code CONFLICT_UPDATE} or {@code CONFLICT_IGNORE} InsertStream row whose key column is absent or null cannot
 * match anything. It used to be INSERTED, and the same row sent again inserted again, so the "upsert" was not idempotent and the
 * UNIQUE index (which accepts any number of null keys) did not stop it. It is refused instead, as a Cypher
 * {@code MERGE (n:T {external_id: row.external_id})} refuses the same row: a failed row with an {@code InsertError} of code
 * {@code MISSING_KEY} whose field names the key column, and nothing stored.
 */
public class InsertStreamMissingKeyIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub authenticatedStub;
  private ArcadeDbServiceGrpc.ArcadeDbServiceStub         asyncAuthenticatedStub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final Channel authenticatedChannel = ClientInterceptors.intercept(channel, new AuthClientInterceptor());
    authenticatedStub = ArcadeDbServiceGrpc.newBlockingStub(authenticatedChannel);
    asyncAuthenticatedStub = ArcadeDbServiceGrpc.newStub(authenticatedChannel);
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private class AuthClientInterceptor implements ClientInterceptor {
    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(final MethodDescriptor<ReqT, RespT> method,
        final CallOptions callOptions, final Channel next) {
      return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(next.newCall(method, callOptions)) {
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

  @Test
  void anUpsertRowWithoutItsKeyIsRefusedOnEveryCall() throws Exception {
    createKeyedType("Doc", "VERTEX", "external_id");

    final GrpcRecord keyless = row("x", int64(1));
    for (int i = 0; i < 3; i++)
      assertRefused(send("Doc", InsertOptions.ConflictMode.CONFLICT_UPDATE, List.of("external_id"), keyless), "external_id");

    // a null value (a GrpcValue with no kind set) is the same as an absent key
    assertRefused(send("Doc", InsertOptions.ConflictMode.CONFLICT_UPDATE, List.of("external_id"),
        row("external_id", nullValue(), "x", int64(1))), "external_id");

    assertThat(count("Doc", null)).isZero();
  }

  @Test
  void anIgnoreRowWithoutItsKeyIsRefusedOnEveryCall() throws Exception {
    createKeyedType("IgnDoc", "DOCUMENT", "external_id");

    for (int i = 0; i < 2; i++)
      assertRefused(send("IgnDoc", InsertOptions.ConflictMode.CONFLICT_IGNORE, List.of("external_id"), row("x", int64(1))),
          "external_id");

    assertThat(count("IgnDoc", null)).isZero();
  }

  @Test
  void anEdgeRowWithoutItsKeyIsRefused() throws Exception {
    cmd("CREATE VERTEX TYPE EV");
    cmd("INSERT INTO EV SET n = 1");
    cmd("INSERT INTO EV SET n = 2");
    createKeyedType("EE", "EDGE", "external_id");
    final String out = firstRid("SELECT FROM EV WHERE n = 1");
    final String in = firstRid("SELECT FROM EV WHERE n = 2");

    for (final InsertOptions.ConflictMode mode : List.of(InsertOptions.ConflictMode.CONFLICT_UPDATE,
        InsertOptions.ConflictMode.CONFLICT_IGNORE))
      assertRefused(send("EE", mode, List.of("external_id"), row("out", string(out), "in", string(in), "w", int64(1))),
          "external_id");

    assertThat(count("EE", null)).isZero();
  }

  @Test
  void aCompositeKeyWithOnePartNullIsRefused() throws Exception {
    cmd("CREATE VERTEX TYPE Pair");
    cmd("CREATE PROPERTY Pair.a INTEGER");
    cmd("CREATE PROPERTY Pair.b INTEGER");
    cmd("CREATE INDEX ON Pair (a, b) UNIQUE");

    for (final InsertOptions.ConflictMode mode : List.of(InsertOptions.ConflictMode.CONFLICT_UPDATE,
        InsertOptions.ConflictMode.CONFLICT_IGNORE)) {
      assertRefused(send("Pair", mode, List.of("a", "b"), row("a", int64(1), "x", int64(1))), "b");
      assertRefused(send("Pair", mode, List.of("a", "b"), row("a", nullValue(), "b", int64(1))), "a");
    }

    assertThat(count("Pair", null)).isZero();
  }

  @Test
  void aKeyedRowNextToAKeylessOneIsStillUpserted() throws Exception {
    createKeyedType("Mixed", "VERTEX", "external_id");

    for (int i = 0; i < 2; i++) {
      final InsertSummary summary = send("Mixed", InsertOptions.ConflictMode.CONFLICT_UPDATE, List.of("external_id"),
          row("x", int64(1)), row("external_id", string("e1"), "x", int64(i)));
      assertThat(summary.getFailed()).isEqualTo(1);
      assertThat(summary.getInserted() + summary.getUpdated()).isEqualTo(1);
      assertThat(summary.getErrorsList().getFirst().getRowIndex()).isZero();
      assertThat(summary.getErrorsList().getFirst().getCode()).isEqualTo("MISSING_KEY");
    }

    assertThat(count("Mixed", null)).isEqualTo(1);
    assertThat(count("Mixed", " WHERE external_id = 'e1' AND x = 1")).isEqualTo(1);
  }

  @Test
  void aKeylessRowIsStillInsertedWhenThereIsNoKeyToMatchOn() throws Exception {
    // CONFLICT_ERROR never matches by key: it inserts and lets a UNIQUE index refuse the duplicate, so a keyless row goes in
    createKeyedType("Plain", "DOCUMENT", "external_id");
    final InsertSummary summary = send("Plain", InsertOptions.ConflictMode.CONFLICT_ERROR, List.of("external_id"), row("x", int64(1)));
    assertThat(summary.getFailed()).isZero();
    assertThat(summary.getInserted()).isEqualTo(1);
  }

  private static void assertRefused(final InsertSummary summary, final String column) {
    assertThat(summary.getInserted()).as("%s", summary).isZero();
    assertThat(summary.getUpdated()).as("%s", summary).isZero();
    assertThat(summary.getFailed()).as("%s", summary).isEqualTo(1);
    assertThat(summary.getErrorsList()).hasSize(1);
    final InsertError error = summary.getErrorsList().getFirst();
    assertThat(error.getRowIndex()).isZero();
    assertThat(error.getCode()).isEqualTo("MISSING_KEY");
    assertThat(error.getField()).isEqualTo(column);
    assertThat(error.getMessage()).contains(column);
  }

  private void createKeyedType(final String type, final String kind, final String key) {
    cmd("CREATE " + kind + " TYPE " + type);
    cmd("CREATE PROPERTY " + type + "." + key + " STRING");
    cmd("CREATE INDEX ON " + type + " (" + key + ") UNIQUE");
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private void cmd(final String sql) {
    final ExecuteCommandResponse resp = authenticatedStub.executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName()).setCredentials(credentials()).setCommand(sql).build());
    assertThat(resp.getSuccess()).as("setup command failed: %s -> %s", sql, resp.getMessage()).isTrue();
  }

  private String firstRid(final String query) {
    final ExecuteQueryResponse resp = authenticatedStub.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).setQuery(query).build());
    return resp.getResults(0).getRecords(0).getRid();
  }

  private long count(final String type, final String where) {
    final ExecuteQueryResponse resp = authenticatedStub.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).setQuery("SELECT count(@rid) AS cnt FROM " + type + (where != null ? where : "")).build());
    return resp.getResults(0).getRecords(0).getPropertiesMap().get("cnt").getInt64Value();
  }

  private static GrpcRecord row(final Object... namesAndValues) {
    final GrpcRecord.Builder builder = GrpcRecord.newBuilder();
    for (int i = 0; i < namesAndValues.length; i += 2)
      builder.putProperties((String) namesAndValues[i], (GrpcValue) namesAndValues[i + 1]);
    return builder.build();
  }

  private static GrpcValue int64(final long value) {
    return GrpcValue.newBuilder().setInt64Value(value).build();
  }

  private static GrpcValue string(final String value) {
    return GrpcValue.newBuilder().setStringValue(value).build();
  }

  private static GrpcValue nullValue() {
    // a GrpcValue with no kind set is how the wire spells null
    return GrpcValue.getDefaultInstance();
  }

  private InsertSummary send(final String type, final InsertOptions.ConflictMode mode, final List<String> keyColumns,
      final GrpcRecord... rows) throws Exception {
    final CountDownLatch done = new CountDownLatch(1);
    final AtomicReference<InsertSummary> summaryRef = new AtomicReference<>();
    final AtomicReference<Throwable> errorRef = new AtomicReference<>();
    final StreamObserver<InsertChunk> req = asyncAuthenticatedStub.insertStream(new StreamObserver<>() {
      @Override
      public void onNext(final InsertSummary s) {
        summaryRef.set(s);
      }

      @Override
      public void onError(final Throwable t) {
        errorRef.set(t);
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    });
    final InsertOptions opts = InsertOptions.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setTargetClass(type).setConflictMode(mode).addAllKeyColumns(keyColumns)
        .setTransactionMode(InsertOptions.TransactionMode.PER_STREAM).build();
    final InsertChunk.Builder chunk = InsertChunk.newBuilder().setSessionId("missing-key").setChunkSeq(0).setLast(true)
        .setOptions(opts);
    for (final GrpcRecord row : rows)
      chunk.addRows(row);
    req.onNext(chunk.build());
    req.onCompleted();
    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    assertThat(errorRef.get()).isNull();
    assertThat(summaryRef.get()).isNotNull();
    return summaryRef.get();
  }
}
