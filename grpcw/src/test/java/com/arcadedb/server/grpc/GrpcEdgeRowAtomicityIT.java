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
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An edge row of {@code BulkInsert} (and so of {@code InsertStream} and {@code InsertBidirectional}, which insert their rows the
 * same way) is atomic: a row reported as failed stores nothing, and a row inserted outside any transaction
 * ({@code transaction_mode = NONE}) is stored and wired. {@code CreateRecord} of an edge answers an endpoint that is no vertex as the
 * caller's mistake.
 */
public class GrpcEdgeRowAtomicityIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final Channel authenticated = ClientInterceptors.intercept(channel, new ClientInterceptor() {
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
    });
    stub = ArcadeDbServiceGrpc.newBlockingStub(authenticated);
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private static GrpcValue text(final String s) {
    return GrpcValue.newBuilder().setStringValue(s).build();
  }

  private ExecuteCommandResponse cmd(final String sql) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCommand(sql).setReturnRows(true).build());
  }

  private long count(final String sql) {
    final ExecuteQueryResponse response = stub.executeQuery(
        ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setQuery(sql).build());
    return response.getResults(0).getRecords(0).getPropertiesMap().get("n").getInt64Value();
  }

  private InsertSummary bulkEdge(final String edgeType, final InsertOptions.TransactionMode mode, final String out, final String in) {
    return stub.bulkInsert(BulkInsertRequest.newBuilder()
        .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(edgeType).setTransactionMode(mode))
        .addRows(GrpcRecord.newBuilder().putProperties("out", text(out)).putProperties("in", text(in))).build());
  }

  private static void assertStatus(final Runnable call, final Status.Code code) {
    assertThatThrownBy(call::run).isInstanceOfSatisfying(StatusRuntimeException.class,
        e -> assertThat(e.getStatus().getCode()).as(e.getStatus().toString()).isEqualTo(code));
  }

  @Test
  void aFailedEdgeRowStoresNoEdge() {
    final long suffix = System.currentTimeMillis();
    final String vType = "AtomicV" + suffix;
    final String eType = "AtomicE" + suffix;
    final String dType = "AtomicD" + suffix;
    cmd("CREATE VERTEX TYPE " + vType);
    cmd("CREATE EDGE TYPE " + eType);
    cmd("CREATE DOCUMENT TYPE " + dType);
    final String from = cmd("CREATE VERTEX " + vType + " SET n = 0").getRecords(0).getRid();
    final String to = cmd("CREATE VERTEX " + vType + " SET n = 1").getRecords(0).getRid();
    final String document = cmd("INSERT INTO " + dType + " SET n = 1").getRecords(0).getRid();
    // a position no record was ever written at, in the bucket of the vertices
    final String missing = from.substring(0, from.indexOf(':') + 1) + "100000";

    for (final InsertOptions.TransactionMode mode : new InsertOptions.TransactionMode[] { InsertOptions.TransactionMode.PER_REQUEST,
        InsertOptions.TransactionMode.PER_BATCH, InsertOptions.TransactionMode.PER_ROW, InsertOptions.TransactionMode.NONE }) {
      for (final String[] endpoints : new String[][] { { from, missing }, { missing, to }, { from, document }, { document, to } }) {
        final InsertSummary summary = bulkEdge(eType, mode, endpoints[0], endpoints[1]);

        assertThat(summary.getInserted()).as("%s %s -> %s", mode, endpoints[0], endpoints[1]).isZero();
        assertThat(summary.getFailed()).as("%s %s -> %s", mode, endpoints[0], endpoints[1]).isEqualTo(1);
        assertThat(count("SELECT count(*) AS n FROM " + eType)).as("edges stored after a failed row, %s %s -> %s", mode, endpoints[0],
            endpoints[1]).isZero();
      }
    }
    assertThat(count("SELECT count(*) AS n FROM (SELECT expand(out('" + eType + "')) FROM " + from + ")")).isZero();
  }

  @Test
  void anEdgeRowInsertedWithoutATransactionIsStoredAndWired() {
    final long suffix = System.currentTimeMillis();
    final String vType = "NoneV" + suffix;
    final String eType = "NoneE" + suffix;
    cmd("CREATE VERTEX TYPE " + vType);
    cmd("CREATE EDGE TYPE " + eType);
    final String from = cmd("CREATE VERTEX " + vType + " SET n = 0").getRecords(0).getRid();
    final String to = cmd("CREATE VERTEX " + vType + " SET n = 1").getRecords(0).getRid();

    // Whether the row finds a transaction depends on what the pooled thread that runs the call did before, so several calls
    for (int call = 1; call <= 4; call++) {
      final InsertSummary summary = bulkEdge(eType, InsertOptions.TransactionMode.NONE, from, to);

      assertThat(summary.getFailed()).as("call %d: %s", call, summary.getErrorsList()).isZero();
      assertThat(summary.getInserted()).as("call %d", call).isEqualTo(1);
      assertThat(count("SELECT count(*) AS n FROM " + eType)).as("call %d", call).isEqualTo(call);
      assertThat(count("SELECT count(*) AS n FROM (SELECT expand(out('" + eType + "')) FROM " + from + ")")).as("call %d", call)
          .isEqualTo(call);
      assertThat(count("SELECT count(*) AS n FROM (SELECT expand(in('" + eType + "')) FROM " + to + ")")).as("call %d", call)
          .isEqualTo(call);
    }
  }

  /**
   * Under {@code NONE} the row commits its own transaction, and a UNIQUE index refuses a duplicate there, after the edge was
   * created. A row the commit refused was not inserted: counted before the commit, it was reported as inserted and as failed.
   */
  @Test
  void anEdgeRowRefusedAtItsOwnCommitIsNotCountedAsInserted() {
    final long suffix = System.currentTimeMillis();
    final String vType = "UniqueV" + suffix;
    final String eType = "UniqueE" + suffix;
    cmd("CREATE VERTEX TYPE " + vType);
    cmd("CREATE EDGE TYPE " + eType);
    cmd("CREATE PROPERTY " + eType + ".code STRING");
    cmd("CREATE INDEX ON " + eType + " (code) UNIQUE");
    final String from = cmd("CREATE VERTEX " + vType + " SET n = 0").getRecords(0).getRid();
    final String to = cmd("CREATE VERTEX " + vType + " SET n = 1").getRecords(0).getRid();

    final BulkInsertRequest request = BulkInsertRequest.newBuilder()
        .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(eType)
            .setTransactionMode(InsertOptions.TransactionMode.NONE).setConflictMode(InsertOptions.ConflictMode.CONFLICT_ERROR))
        .addRows(GrpcRecord.newBuilder().putProperties("out", text(from)).putProperties("in", text(to)).putProperties("code", text("a")))
        .build();

    final InsertSummary first = stub.bulkInsert(request);
    assertThat(first.getInserted()).as("first: %s", first.getErrorsList()).isEqualTo(1);
    assertThat(first.getFailed()).isZero();

    final InsertSummary duplicate = stub.bulkInsert(request);
    assertThat(duplicate.getFailed()).as("duplicate: %s", duplicate.getErrorsList()).isEqualTo(1);
    assertThat(duplicate.getInserted()).as("a row its commit refused is not inserted").isZero();
    assertThat(count("SELECT count(*) AS n FROM " + eType)).isEqualTo(1);
    assertThat(count("SELECT count(*) AS n FROM (SELECT expand(out('" + eType + "')) FROM " + from + ")")).isEqualTo(1);
  }

  @Test
  void createRecordOfAnEdgeAnswersAnEndpointThatIsNoVertexAsTheCallersMistake() {
    final long suffix = System.currentTimeMillis();
    final String vType = "CreateV" + suffix;
    final String eType = "CreateE" + suffix;
    final String dType = "CreateD" + suffix;
    cmd("CREATE VERTEX TYPE " + vType);
    cmd("CREATE EDGE TYPE " + eType);
    cmd("CREATE DOCUMENT TYPE " + dType);
    final String from = cmd("CREATE VERTEX " + vType + " SET n = 0").getRecords(0).getRid();
    final String document = cmd("INSERT INTO " + dType + " SET n = 1").getRecords(0).getRid();
    final String missing = from.substring(0, from.indexOf(':') + 1) + "100000";

    for (final String[] endpoints : new String[][] { { from, document }, { document, from } })
      assertStatus(() -> stub.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setType(eType)
          .setRecord(GrpcRecord.newBuilder().putProperties("out", text(endpoints[0])).putProperties("in", text(endpoints[1]))).build()),
          Status.Code.INVALID_ARGUMENT);
    assertStatus(() -> stub.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setType(eType)
        .setRecord(GrpcRecord.newBuilder().putProperties("out", text(from)).putProperties("in", text(missing))).build()),
        Status.Code.NOT_FOUND);
    assertThat(count("SELECT count(*) AS n FROM " + eType)).isZero();
  }
}
